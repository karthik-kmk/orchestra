import { useQuery } from "@tanstack/react-query";
import { collect, read, type S } from "./api";
async function batches<A, B>(values: A[], work: (item: A) => Promise<B>) {
  const result: B[] = [];
  for (let i = 0; i < values.length; i += 4)
    result.push(...(await Promise.all(values.slice(i, i + 4).map(work))));
  return result;
}
export function useCatalog() {
  return useQuery({
    queryKey: ["catalog"],
    queryFn: async ({ signal }) => {
      const defs = await collect<S["TaskDefinition"]>(
        "task-definitions",
        signal,
      );
      return (
        await batches(defs, async (d) =>
          (
            await collect<S["TaskVersion"]>(
              "task-definitions/" + d.id + "/versions",
              signal,
            )
          ).map((v) => ({ ...v, category: d.category })),
        )
      ).flat();
    },
    staleTime: 20000,
  });
}
// Execution and schedule contracts carry only a version UUID. Resolve it through public version summaries.
export function usePinned(id: string) {
  return useQuery({
    queryKey: ["pinned", id],
    enabled: !!id,
    staleTime: Infinity,
    queryFn: async ({ signal }) => {
      const flows = await collect<S["WorkflowView"]>("workflows", signal);
      for (let i = 0; i < flows.length; i += 4) {
        const summaries = await batches(
          flows.slice(i, i + 4).filter((w) => w.latest_version),
          (w) =>
            collect<S["Summary"]>("workflows/" + w.id + "/versions", signal),
        );
        const exact = summaries.flat().find((v) => v.id === id);
        if (exact)
          return read<S["VersionView"]>(
            "workflows/" + exact.workflow_id + "/versions/" + exact.version,
            signal,
          );
      }
      throw new Error(
        "Pinned version could not be resolved. Refresh to retry.",
      );
    },
  });
}
export const contract = (n: S["Node"], versions: S["TaskVersion"][]) =>
  versions.find((v) => v.name === n.type && v.version === n.task_version);
