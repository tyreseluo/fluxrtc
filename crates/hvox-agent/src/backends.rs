//! Bounded, turn-scoped model ports. The host supplies codecs and transport.
//! A backend can produce untrusted drafts, never approvals or dispatches.
use crate::{ActionDraft, AgentSession, PcmFrame10ms, StreamKey, TurnError, TurnToken};
use std::future::Future;
use tokio::{sync::mpsc, time::Instant};

const MAX_TEXT_BYTES: usize = 16_384;
const MAX_MESSAGES: usize = 128;

pub trait SttBackend: Send {
    /// Return a finalized utterance or None while collecting frames.
    fn transcribe(
        &mut self,
        frame: PcmFrame10ms,
    ) -> impl Future<Output = Result<Option<String>, TurnError>> + Send;
}

pub trait TtsBackend: Send {
    /// Stream synthesized PCM through VoiceIo::send. The session owns the
    /// deadline and drops this future if the turn is cancelled.
    fn synthesize(
        &mut self,
        text: &str,
        output: &VoiceIo,
    ) -> impl Future<Output = Result<(), TurnError>> + Send;
}

pub trait RealtimeVoiceBackend: Send + 'static {
    fn run(self, io: VoiceIo) -> impl Future<Output = Result<(), TurnError>> + Send;
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(
    clippy::large_enum_variant,
    reason = "inline fixed PCM avoids allocation per block"
)]
pub enum VoiceInput {
    Audio(PcmFrame10ms),
    Text(String),
}
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(
    clippy::large_enum_variant,
    reason = "inline fixed PCM avoids allocation per block"
)]
pub enum VoiceOutput {
    Audio(PcmFrame10ms),
    Text(String),
    Proposal(ActionDraft),
}

#[derive(Clone)]
struct Context {
    key: StreamKey,
    token: TurnToken,
    deadline: Instant,
}
impl Context {
    fn check(&self) -> Result<(), TurnError> {
        if !self.token.is_current() {
            Err(TurnError::Cancelled)
        } else if Instant::now() >= self.deadline {
            Err(TurnError::Deadline)
        } else {
            Ok(())
        }
    }
    fn check_audio(&self, frame: &PcmFrame10ms) -> Result<(), TurnError> {
        if !self.key.matches(frame) {
            Err(TurnError::WrongStream)
        } else if frame.turn_id != self.token.id() {
            Err(TurnError::Cancelled)
        } else {
            Ok(())
        }
    }
}

/// Realtime backend endpoint, consumed by exactly one worker.
pub struct VoiceIo {
    ctx: Context,
    input: mpsc::Receiver<VoiceInput>,
    output: mpsc::Sender<Result<VoiceOutput, TurnError>>,
}
impl VoiceIo {
    pub fn key(&self) -> StreamKey {
        self.ctx.key
    }
    pub fn token(&self) -> TurnToken {
        self.ctx.token.clone()
    }
    pub fn deadline(&self) -> Instant {
        self.ctx.deadline
    }
    pub async fn recv(&mut self) -> Option<VoiceInput> {
        self.input.recv().await
    }
    pub async fn send(&self, msg: VoiceOutput) -> Result<(), TurnError> {
        self.ctx.check()?;
        match &msg {
            VoiceOutput::Audio(f) => self.ctx.check_audio(f)?,
            VoiceOutput::Text(t) if t.len() > MAX_TEXT_BYTES => return Err(TurnError::TooLarge),
            VoiceOutput::Proposal(d)
                if d.payload_json.len()
                    + d.action_kind.len()
                    + d.proposal_id.len()
                    + d.title.len()
                    + d.summary.len()
                    > MAX_TEXT_BYTES =>
            {
                return Err(TurnError::TooLarge)
            }
            _ => {}
        }
        self.output
            .send(Ok(msg))
            .await
            .map_err(|_| TurnError::Closed)
    }
}

/// Host endpoint. Dropping it aborts work even if the driver forgot to send
/// an explicit cancellation. Encoded audio still goes through PacedProducer.
pub struct VoiceClient {
    ctx: Context,
    input: mpsc::Sender<VoiceInput>,
    output: mpsc::Receiver<Result<VoiceOutput, TurnError>>,
    worker: tokio::task::JoinHandle<()>,
    _awake: crate::session::AwakeGuard,
}
impl VoiceClient {
    pub fn try_send(&self, msg: VoiceInput) -> Result<(), TurnError> {
        self.ctx.check()?;
        match &msg {
            VoiceInput::Audio(f) => self.ctx.check_audio(f)?,
            VoiceInput::Text(t) if t.len() > MAX_TEXT_BYTES => return Err(TurnError::TooLarge),
            _ => {}
        }
        self.input.try_send(msg).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => TurnError::Full,
            mpsc::error::TrySendError::Closed(_) => TurnError::Closed,
        })
    }
    pub async fn recv(&mut self) -> Result<VoiceOutput, TurnError> {
        self.ctx
            .token
            .run_until(self.ctx.deadline, self.output.recv())
            .await?
            .unwrap_or(Err(TurnError::Closed))
    }
}
impl Drop for VoiceClient {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

impl AgentSession {
    /// Explicit wake. Passive capture never starts a model task.
    /// Call within a Tokio runtime. The deadline covers the entire worker,
    /// including blocked sends, provider calls and idle waits.
    pub fn awaken(
        &mut self,
        backend: impl RealtimeVoiceBackend,
        deadline: Instant,
        capacity: usize,
    ) -> Result<VoiceClient, TurnError> {
        if !(1..=MAX_MESSAGES).contains(&capacity) {
            return Err(TurnError::TooLarge);
        }
        if Instant::now() >= deadline {
            return Err(TurnError::Deadline);
        }
        let awake = self.begin_response()?;
        let ctx = Context {
            key: self.key(),
            token: self.token(),
            deadline,
        };

        let (input, rx) = mpsc::channel(capacity);
        let (tx, output) = mpsc::channel(capacity);
        let io = VoiceIo {
            ctx: ctx.clone(),
            input: rx,
            output: tx.clone(),
        };
        let token = ctx.token.clone();
        let worker_guard = awake.clone();
        let worker = tokio::spawn(async move {
            let _awake = worker_guard;
            let run = async {
                if let Err(error) = backend.run(io).await {
                    let _ = tx.send(Err(error)).await;
                }
            };
            let _ = token.run_until(deadline, run).await;
        });
        Ok(VoiceClient {
            ctx,
            input,
            output,
            worker,
            _awake: awake,
        })
    }
}

#[derive(Default)]
pub struct EchoPassthroughVoiceBackend;
impl RealtimeVoiceBackend for EchoPassthroughVoiceBackend {
    async fn run(self, mut io: VoiceIo) -> Result<(), TurnError> {
        while let Some(input) = io.recv().await {
            io.send(match input {
                VoiceInput::Audio(frame) => VoiceOutput::Audio(frame),
                VoiceInput::Text(text) => VoiceOutput::Text(text),
            })
            .await?;
        }
        Ok(())
    }
}

/// Offline text advisor. Explicit "task <id> <kind> <instruction>" yields
/// a draft preserving the original instruction. Other questions stay text.
#[derive(Default)]
pub struct RuleAdvisorBackend;
impl RuleAdvisorBackend {
    pub fn respond(text: &str) -> VoiceOutput {
        let text = text.trim();
        if let Some(task) = text.strip_prefix("task ") {
            let mut fields = task.splitn(3, ' ');
            if let (Some(id), Some(kind), Some(instruction)) =
                (fields.next(), fields.next(), fields.next())
            {
                if !id.is_empty() && !kind.is_empty() && !instruction.trim().is_empty() {
                    return VoiceOutput::Proposal(ActionDraft {
                        proposal_id: id.into(),
                        title: instruction.chars().take(60).collect(),
                        summary: instruction.into(),
                        action_kind: kind.into(),
                        payload_json: serde_json::json!({"instruction":instruction}).to_string(),
                    });
                }
            }
        }
        let quote: String = text.chars().take(72).collect();
        VoiceOutput::Text(format!(
            "关于「{quote}」，建议先明确验收条件和负责人，再验证风险。"
        ))
    }
}
impl RealtimeVoiceBackend for RuleAdvisorBackend {
    async fn run(self, mut io: VoiceIo) -> Result<(), TurnError> {
        while let Some(input) = io.recv().await {
            if let VoiceInput::Text(text) = input {
                io.send(Self::respond(&text)).await?;
            }
        }
        Ok(())
    }
}

/// Cancellable STT → offline advice → streaming TTS reference pipeline.
pub struct SpeechPipeline<S, T> {
    pub stt: S,
    pub tts: T,
}
impl<S: SttBackend + 'static, T: TtsBackend + 'static> RealtimeVoiceBackend
    for SpeechPipeline<S, T>
{
    async fn run(mut self, mut io: VoiceIo) -> Result<(), TurnError> {
        while let Some(input) = io.recv().await {
            let text = match input {
                VoiceInput::Audio(frame) => match self.stt.transcribe(frame).await? {
                    Some(t) => t,
                    None => continue,
                },
                VoiceInput::Text(t) => t,
            };
            let result = RuleAdvisorBackend::respond(&text);
            if let VoiceOutput::Text(answer) = &result {
                io.send(result.clone()).await?;
                self.tts.synthesize(answer, &io).await?;
            } else {
                io.send(result).await?;
            }
        }
        Ok(())
    }
}
