/** Keeps a client-owned completed table inside the shared browser result budget. */
export class ClientResultRetention {
  constructor(budget, onEvict) {
    this.budget = budget;
    this.onEvict = onEvict;
    this.owner = null;
  }

  retainUnclaimed(requestId, result) {
    if (!result) return false;
    const owner = Symbol(`engine-result-${requestId}`);
    const evict = () => {
      if (this.owner !== owner) return;
      this.owner = null;
      this.onEvict(result);
    };
    if (!this.budget.retainActive(requestId, owner, result.byteLength, evict)) return false;
    this.owner = owner;
    return true;
  }

  release() {
    if (this.owner === null) return;
    const owner = this.owner;
    this.owner = null;
    this.budget.releaseRetained(owner);
  }
}
