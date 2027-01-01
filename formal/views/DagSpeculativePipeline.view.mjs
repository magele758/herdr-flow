export const title = "DAG scheduling and speculative repair";

const shards = ["A", "B", "C", "D"];
const dependencies = { A: [], B: [], C: ["A", "B"], D: ["A"] };
const phaseLabels = {
  queued: "Waiting to start",
  running: "Worker running",
  ready: "Ready to integrate",
  accepted: "Accepted",
  failed: "Failed",
  blocked: "Blocked by a dependency",
};

export function state(v) {
  const regions = {
    Integration: shards.includes(v.mergingTask)
      ? `Merging shard ${v.mergingTask}`
      : "Ready for the next merge",
  };
  for (const shard of shards) {
    let label = phaseLabels[v.status?.[shard]] ?? "Status unavailable";
    if (v.winner?.[shard] && v.winner[shard] !== "none") {
      label = "Repair selected, " + label.toLowerCase();
    } else if (v.retried?.includes(shard) && v.status?.[shard] === "running") {
      label = "Comparing repair candidates";
    }
    if (v.claims?.includes(shard)) label += ", holding a shared write claim";
    if (v.status?.[shard] === "accepted" && !v.merged?.includes(shard)) {
      label += " before integration";
    }
    regions[`Shard ${shard}`] = label;
  }
  return regions;
}

export function step(action, from, to) {
  if (action === "Init") return "Queue all shards";
  if (!from || !to) return "Advance the pipeline";
  if (!shards.includes(from.mergingTask) && shards.includes(to.mergingTask)) {
    return `Begin merging shard ${to.mergingTask}`;
  }
  const changed = shards.filter((shard) => from.status?.[shard] !== to.status?.[shard]);
  const shard = changed[0];
  if (shard) {
    const names = changed.join(", ");
    switch (to.status[shard]) {
      case "running":
        if (dependencies[shard].some((dependency) => from.status?.[dependency] !== "accepted")) {
          return `Start shard ${shard} before its dependencies are accepted`;
        }
        return to.claims?.includes(shard)
          ? `Start shard ${shard} and claim its shared write scope`
          : `Start shard ${shard}`;
      case "ready": {
        const winner = to.winner?.[shard];
        if (!winner || winner === "none") return `Mark shard ${shard} ready to integrate`;
        const score = to.repairScore?.[shard]?.[winner];
        return score > 0 && score < 70
          ? `Choose a repair below the minimum score for shard ${shard}`
          : `Choose a repair for shard ${shard}`;
      }
      case "accepted":
        if (from.mergingTask === shard) return `Finish merging shard ${shard} and accept it`;
        if (shards.includes(from.mergingTask)) {
          return `Accept shard ${shard} during the merge for shard ${from.mergingTask}`;
        }
        if (to.merged?.includes(shard)) return `Accept the shared wave of shards ${names}`;
        return `Accept shard ${shard} before integrating its changes`;
      case "failed":
        return `Record a failure for shard ${shard}`;
      case "blocked":
        return `Mark dependent shards ${names} blocked`;
    }
  }
  if (!from.quotaUsed && to.quotaUsed) return "Switch to a healthy runner after quota exhaustion";
  if ((to.retried?.length ?? 0) > (from.retried?.length ?? 0)) {
    return "Start parallel repairs on different runner families";
  }
  if (shards.some((id) => (to.repairDone?.[id]?.length ?? 0) > (from.repairDone?.[id]?.length ?? 0))) {
    return "Record a completed repair and its audit result";
  }
  return "Stay at the current pipeline state";
}
