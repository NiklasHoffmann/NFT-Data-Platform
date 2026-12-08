/** The part of a BullMQ worker that shutting down needs. */
export type ClosableWorker = {
  name: string;
  close(force?: boolean): Promise<void>;
};

export type CloseWorkersResult = "drained" | "timed_out";

/**
 * Closes the workers and waits for their active jobs to finish. If that takes longer than
 * `timeoutMs`, the remaining workers are closed with force: their jobs are left unfinished,
 * BullMQ's stalled-job check hands them to the next worker, and the process can exit before
 * Docker's stop_grace_period runs out and kills it.
 */
export async function closeWorkers(
  workers: ClosableWorker[],
  timeoutMs: number
): Promise<CloseWorkersResult> {
  const graceful = Promise.all(workers.map((worker) => worker.close())).then(() => "drained" as const);
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<"timed_out">((resolve) => {
    timer = setTimeout(() => resolve("timed_out"), timeoutMs);
  });

  const result = await Promise.race([graceful, timeout]);
  clearTimeout(timer);

  if (result === "timed_out") {
    console.warn("[worker] active jobs did not finish in time, closing with force", {
      timeoutMs,
      workers: workers.map((worker) => worker.name)
    });
    await Promise.all(workers.map((worker) => worker.close(true).catch(() => undefined)));
  }

  return result;
}
