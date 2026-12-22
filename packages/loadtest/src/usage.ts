import { performance } from "node:perf_hooks";

export interface Usage {
  /** Share of the time the event loop was busy, 0 to 1. Near 1, the process is the bottleneck. */
  readonly busy: number;
  readonly cpuMs: number;
}

/** Measure this process from now until the returned function is called. */
export function measureUsage(): () => Usage {
  const loop = performance.eventLoopUtilization();
  const cpu = process.cpuUsage();
  return () => {
    const { user, system } = process.cpuUsage(cpu);
    return {
      busy: performance.eventLoopUtilization(loop).utilization,
      cpuMs: (user + system) / 1000,
    };
  };
}
