export const title = "Compute pool leases and verification";

const breakerLabels = {
  CLOSED: "Accepting leases",
  OPEN: "In cooldown",
  HALF_OPEN: "Accepting trial leases",
};

const runnerLabels = {
  1: "the first remote runner",
  2: "the second remote runner",
  3: "the local runner",
};

const outcomeLabels = {
  pass: "Pass",
  verify_fail: "Command failed",
  remote_env_error: "Runner environment failed",
  timeout: "Timed out",
  aborted: "Cancelled",
};

function lastOutcome(trace) {
  return Object.values(trace).at(-1);
}

export function state(v) {
  const current = v.s;
  if (current.pc === "pool") {
    const leased = Object.values(current.lease).filter((slot) => slot !== 0);
    const slots = ["Both slots idle", "One slot leased", "Both slots leased"];
    const allocation = new Set(leased).size === leased.length
      ? slots[leased.length]
      : "Two jobs share a slot";
    return ["Manage shared slots", breakerLabels[current.breaker], allocation];
  }

  const request = current.n === 1 ? "Verify one command" : "Verify a command sequence";
  switch (current.pc) {
    case "dispatch":
      return [request, "Ready to start"];
    case "run":
      return [request, `Run on ${runnerLabels[current.host]}`];
    case "finish":
      return [request, "Attempt ended", outcomeLabels[lastOutcome(current.trace)]];
    case "done":
      return [request, "Result returned", current.cache === "hit"
        ? "Cached pass"
        : outcomeLabels[current.answer]];
  }
}

export function step(action, from, to) {
  const previous = from.s;
  const next = to.s;
  switch (previous.pc) {
    case "pool": {
      if (next.event === "grant") {
        const job = Object.keys(next.lease).find((key) => next.lease[key] !== previous.lease[key]);
        const slot = next.lease[job];
        if (Object.values(previous.lease).includes(slot)) return "Lease a slot already in use";
        return previous.warm.includes(slot) ? "Lease a warm slot" : "Lease an available slot";
      }
      if (next.event === "tick") return "Cooldown expires";
      const outcome = outcomeLabels[next.event];
      return `Release the slot after the attempt ends (${outcome})`;
    }
    case "dispatch":
      return next.cache === "hit" ? "Return a cached pass" : "Start verification";
    case "run": {
      const result = lastOutcome(next.trace);
      if (next.event === "exit1" && result === "remote_env_error") {
        return "Classify a failed command as a runner failure";
      }
      return outcomeLabels[result];
    }
    case "finish":
      return next.pc === "run"
        ? `Retry on ${runnerLabels[next.host]}`
        : `Return the result (${outcomeLabels[next.answer]})`;
    case "done":
      return "Keep the completed result";
    default:
      return action === "Next" ? "Update verification" : "Wait";
  }
}
