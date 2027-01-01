export const title = "Worktree cleanup safety";

const entries = {
  reconcile: "Reconcile a run",
  watch: "Coordinator watchdog",
  prune: "Prune a run",
  stop: "Stop a run with explicit discard",
};

const phases = {
  scan: "Check run status and liveness",
  take: "Try to acquire the cleanup lock",
  pipe: "Read the coordinator pipe",
  wait: "Wait for the coordinator lock",
  tryWatch: "Try to acquire the watchdog lock",
  locked: "Check eligibility under the lock",
  release: "Finish locked cleanup",
  plan: "Check whether Git cleanup is safe",
  remove: "Recheck before removing the checkout",
  ref: "Recheck before deleting the branch",
  evidence: "Check media and delivery records",
  done: "Cleanup finished",
};

export function state(v) {
  return [entries[v.s.via], phases[v.s.pc]];
}

export function step(action, from, to) {
  const before = from.s;
  const after = to.s;

  switch (before.pc) {
    case "scan":
      if (after.pc === "take") return "Try locking the run for reconciliation";
      return before.apply ? "Leave the run alone" : "Preview without changing the run";
    case "take":
      if (after.pc === "done") return "Leave the run alone because the lock is busy";
      if (after.status !== before.status) return "Acquire the lock and see that the run now awaits closeout";
      return "Acquire the lock and re-read the run status";
    case "pipe":
      if (before.pipe === "OK") return "Exit after coordinator success";
      if (after.pc === "wait") return "Wait for lock release after end of pipe";
      return "Exit after the watchdog lock wait expires";
    case "wait":
      if (after.pc === "locked") return "Proceed while the coordinator still holds the lock";
      return "Observe the coordinator lock release";
    case "tryWatch":
      return "Acquire the watchdog lock";
    case "locked":
      if (!after.cancelled) return "Leave the run in its current status";
      if (after.closed.includes("caller")) return "Cancel the run and close the calling terminal";
      if (after.closed.includes("worker")) return "Cancel the run and close its worker terminal";
      return "Cancel the run without closing a terminal";
    case "release":
      if (after.pc === "release") return "Keep the cleanup lock held";
      return "Release the cleanup lock";
    case "plan":
      if (after.pc === "remove") return "Plan checkout removal";
      return before.apply ? "Preserve the checkout" : "Preview Git cleanup";
    case "remove":
      if (after.pc === "ref") return "Remove the checkout";
      return "Keep the checkout after the Git recheck";
    case "ref":
      if (after.gone.includes("branch")) return "Delete the branch";
      return "Keep the branch after the Git recheck";
    case "evidence":
      if (!before.apply) return "Preview evidence cleanup";
      if (after.gone.includes("verdict")) return "Delete protected verdict and delivery records";
      if (after.outcome !== before.outcome) return "Mark stale judging as failed and keep its record";
      if (after.gone.includes("video")) return "Prune unprotected media";
      return "Keep the media and delivery records";
    case "done":
      return "Stay finished";
    default:
      return "Advance cleanup";
  }
}
