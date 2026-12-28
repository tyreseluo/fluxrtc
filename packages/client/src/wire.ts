export const PROTOCOL_VERSION = 1;
export type MediaKind = "audio" | "camera" | "screen_share" | "screen_audio";
export type QualityLayer = "audio_only" | "low" | "medium" | "high";
export type CompanionBadge = {
  agent_id: string;
  display_name: string;
  active: boolean;
};
export type EntityKind =
  | { kind: "human" }
  | { kind: "room_agent"; agent_id: string }
  | {
      kind: "companion_agent";
      agent_id: string;
      owner_peer_id: string;
      lease_expires_at: number;
    }
  | { kind: "observer_tap"; observer_id: string; consent_token: string };
export type MediaState = {
  audio_muted: boolean;
  video_muted: boolean;
  screen_sharing: boolean;
};
export type ParticipantSummary = MediaState & {
  peer_id: string;
  display_name: string;
  entity: EntityKind;
  companion_count: number;
  companions: CompanionBadge[];
};
export type CreateRoomRequest = {
  room_id?: string;
  passcode?: string;
  host_passcode?: string;
};
export type RoomInfo = {
  room_id: string;
  room_epoch: number;
  has_passcode: boolean;
  has_host_passcode: boolean;
  participant_count: number;
};
export type JoinRoomRequest = {
  protocol_version?: 1;
  display_name: string;
  passcode?: string | null;
  resume_ticket?: string | null;
  companions?: CompanionBadge[];
};
export type IceServerConfig = {
  urls: string[];
  username: string | null;
  credential: string | null;
};
export type JoinRoomResponse = {
  protocol_version: 1;
  room_id: string;
  room_epoch: number;
  peer_id: string;
  session_ticket: string;
  resume_ticket: string;
  ws_url: string;
  ice_servers: IceServerConfig[];
};
export type SignedWhisperGrant = { payload_b64: string; mac_b64: string };
export type ActionProposalStatus =
  "pending" | "approved" | "dismissed" | "expired";
export type ActionProposal = {
  proposal_id: string;
  room_id: string;
  owner_peer_id: string;
  agent_id: string;
  version: number;
  title: string;
  summary: string;
  action_kind: string;
  payload_json: string;
  payload_sha256: string;
  expires_at_us: number;
  status: ActionProposalStatus;
};
export type ActionApprovalDecision = {
  proposal_id: string;
  room_id: string;
  approver_peer_id: string;
  expected_version: number;
  expected_payload_sha256: string;
  approved: boolean;
  decided_at_us: number;
};
export type ActionReceipt = {
  proposal_id: string;
  version: number;
  status: ActionProposalStatus;
  dispatch_id: string | null;
};
export type LayerDemandNotice = {
  room_id: string;
  publisher_id: string;
  kind: MediaKind;
  active_layers: QualityLayer[];
  degraded_reason:
    | "none"
    | "subscriber_choice"
    | "bandwidth_budget"
    | "queue_delay_exceeded"
    | "packet_loss_recovery";
};
export type BargeInNotice = {
  room_id: string;
  owner_peer_id: string;
  cancelled_turn: number;
  next_turn: number;
  detected_at: number;
  reason:
    | "near_end_speech_detected"
    | "explicit_user_cancel"
    | "scope_revoked"
    | "turn_timeout";
};
export type Description =
  { type: "sdp_offer"; sdp: string } | { type: "sdp_answer"; sdp: string };
export type Signal =
  | Description
  | {
      type: "ice_candidate";
      candidate: string;
      sdp_mid: string | null;
      sdp_mline_index: number | null;
    };
type Request = { request_id: number; dedicated_mid: string };
export type HvoxClientMsg =
  | Signal
  | { type: "auth"; protocol_version: 1; session_ticket: string }
  | {
      type: "set_subscription";
      publisher_id: string;
      kind: MediaKind;
      layer: QualityLayer | null;
    }
  | { type: "update_companions"; companions: CompanionBadge[] }
  | ({ type: "update_media_state"; presentation_mids: string[] } & MediaState)
  | ({
      type: "request_whisper_grant";
      target_agent_ids: string[];
      ttl_ms: number;
    } & Request)
  | ({ type: "activate_whisper_track"; grant: SignedWhisperGrant } & Request)
  | { type: "revoke_whisper_scope"; scope_epoch: number }
  | { type: "cancel_agent_turn"; reason: string }
  | { type: "decide_action_proposal"; decision: ActionApprovalDecision }
  | { type: "ping"; client_ts_us: number };
export type DownlinkMapped = {
  type: "downlink_mapped";
  stream_id: string;
  mid: string;
  publisher_id: string;
  kind: MediaKind;
  generation: number;
};
export type DownlinkUnmapped = {
  type: "downlink_unmapped";
  mid: string;
  generation: number;
};
export type HvoxServerMsg =
  | Description
  | {
      type: "welcome";
      protocol_version: 1;
      room_id: string;
      room_epoch: number;
      self_peer_id: string;
      participants: ParticipantSummary[];
    }
  | { type: "peer_joined"; participant: ParticipantSummary }
  | { type: "peer_left"; peer_id: string }
  | {
      type: "companions_updated";
      peer_id: string;
      companion_count: number;
      companions: CompanionBadge[];
    }
  | ({ type: "peer_media_updated"; peer_id: string } & MediaState)
  | DownlinkMapped
  | DownlinkUnmapped
  | ({
      type: "whisper_grant_issued";
      grant: SignedWhisperGrant;
      scope_epoch: number;
      expires_at_us: number;
    } & Request)
  | ({ type: "whisper_track_activated"; scope_epoch: number } & Request)
  | { type: "whisper_scope_revoked"; scope_epoch: number }
  | { type: "layer_demand"; notice: LayerDemandNotice }
  | { type: "agent_barge_in"; notice: BargeInNotice }
  | { type: "agent_turn_cancelled"; reason: string }
  | {
      type: "agent_ear_piece_text";
      agent_id: string;
      scope_epoch: number;
      markdown: string;
    }
  | { type: "action_proposed"; proposal: ActionProposal }
  | { type: "action_finalized"; receipt: ActionReceipt }
  | { type: "pong"; client_ts_us: number; server_ts_us: number }
  | { type: "error"; code: string; message: string };
export type RegionEdgeInfo = {
  id: string;
  label: string;
  api_base_url: string;
};
export type RegionDirectoryResponse = {
  canonical_base_url: string;
  current_node_id: string;
  current_node_label: string;
  edges: RegionEdgeInfo[];
};
