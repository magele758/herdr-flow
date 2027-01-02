export const title = "Delivery guardrails";

const gracePolls = 2;

const phases = {
  pending: "Delivery requested",
  preview_delivered: "Preview of a finished delivery",
  qa_probe: "Checking previous QA evidence",
  judging: "Release review in progress",
  orphan_judge: "Checking a stalled review",
  late_judge: "Stalled review marked failed",
  closing_out: "Applying the delivery target",
  ci: "Waiting for pull request checks",
  pr_accepted: "Pull request accepted",
  shipping: "Running the ship step",
  post_verifying: "Checking the shipped result",
};

const decisions = {
  ship: "Release approved",
  fix: "Review requests changes",
  ask_human: "Review needs a human decision",
  abort: "Review rejected the release",
};

const results = {
  pending: "Delivery deferred",
  delivered: "Delivery finished",
  needs_fix: "Changes required",
  needs_human: "Human action required",
  aborted: "Delivery stopped",
  failed: "Delivery failed",
};

const acceptance = {
  direct: "The pull request merges directly",
  observed: "The pull request is already merged",
  blocked_auto: "Automatic merge is enabled for the blocked pull request",
  no_workflow_auto: "Automatic merge is enabled with no expected workflows",
};

const outcomes = {
  plan: "The request returns a plan",
  resume_shortcut: "The previous delivery result is returned",
  judge: "The review outcome is returned",
  reap_skip: "The existing delivery result is kept",
  reaped: "The stalled review is marked failed",
  missing_custom_ship_config: "The custom ship command needs configuration",
  target_failed: "The delivery target fails",
  target_only: "The delivery target finishes",
  ci_timeout: "The pull request checks time out",
  ci_failed: "The pull request checks fail",
  pr_merge_failed: "The pull request cannot be accepted",
  ship_only: "The ship step finishes",
  forbidden_ship: "A guardrail blocks the ship step",
  rollback: "Delivery rolls back after a failure",
  post_verified: "The shipped result passes verification",
};

export function state(v) {
  const delivery = v.s;
  switch (delivery.phase) {
    case "orphan_judge":
      if (delivery.age >= gracePolls) return "Stalled review is overdue";
      return phases.orphan_judge;
    case "judged":
      return decisions[delivery.decision];
    case "returned":
      return results[delivery.status];
    default:
      return phases[delivery.phase];
  }
}

export function step(action, from, to) {
  const before = from.s;
  const after = to.s;

  switch (after.phase) {
    case "preview_delivered":
      return "A preview is requested for a finished delivery";
    case "qa_probe":
      return "Previous QA evidence is checked";
    case "judging":
      if (before.phase === "judging") return "A backup review is attempted";
      if (before.qa === "drift") return "QA evidence changed before release review";
      return "A fresh release review starts";
    case "judged":
      if (after.route === "approved") return "A human approves delivery";
      if (after.route === "resume") return "Delivery resumes with the recorded approval";
      if (after.route === "qa") {
        if (after.qa === "drift") return "Changed QA evidence is reused";
        return "Previous QA evidence is reused";
      }
      if (before.phase === "late_judge") return "The stalled reviewer returns a late approval";
      return "The release review reaches a decision";
    case "orphan_judge":
      if (before.phase === "pending") return "An unfinished review is found";
      if (after.age >= gracePolls) return "The review reaches its cleanup deadline";
      return "The unfinished review is still waiting";
    case "late_judge":
      return "Cleanup marks a still-running review failed";
    case "closing_out":
      return "The delivery target starts";
    case "ci":
      if (before.phase !== "ci") return "The pull request opens and waits for checks";
      if (after.auto && !before.auto) return "Automatic merge is enabled while checks run";
      if (after.tried && !before.tried) return "Automatic merge is attempted";
      return "Another check result is awaited";
    case "pr_accepted": {
      const registering = after.obs[4] < after.expect || after.obs[2] === "unstable";
      if (after.outcome === "direct" && after.age < gracePolls && registering) {
        return "The pull request merges before the expected checks register";
      }
      return acceptance[after.outcome];
    }
    case "shipping":
      return "The ship step starts";
    case "post_verifying":
      return "The shipped result is verified";
    case "returned":
      return outcomes[after.outcome] ?? acceptance[after.outcome];
    default:
      return "Delivery continues";
  }
}
