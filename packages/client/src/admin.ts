import type { ActionProposal } from "./wire.js";
import { rest, roomPath, checkedBase } from "./network.js";
export type CompanionRegistration = { peer_id: string; agent_ids: string[] };
/** Use in a trusted host process only. Never follows redirects or discovers alternate hosts. */
export class HvoxAdminClient {
  #pass: string;
  constructor(
    private readonly base: string,
    hostPasscode: string,
  ) {
    checkedBase(base);
    if (!hostPasscode) throw new Error("Host credential required");
    this.#pass = hostPasscode;
  }
  async proposeAction(proposal: ActionProposal) {
    await rest(
      [this.base],
      roomPath(proposal.room_id) + "/proposals",
      proposal,
      this.#pass,
    );
  }
  async registerTrustedCompanions(
    roomId: string,
    request: CompanionRegistration,
  ) {
    await rest(
      [this.base],
      roomPath(roomId) + "/companions",
      request,
      this.#pass,
    );
  }
}

export { HvoxAdminClient as FluxAdminClient };
