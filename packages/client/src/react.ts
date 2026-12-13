/**
 * React binding for @geltraxgt/restless-client. React is an optional peer:
 * importing @geltraxgt/restless-client does not pull this in; import the hook
 * explicitly from "@geltraxgt/restless-client/react".
 *
 *   const tasks = useLive<Task[]>(client, "tasks", {});
 *   if (tasks === undefined) return <p>loading…</p>;
 */
import { useEffect, useState } from "react";
import type { RestlessClient } from "./index.js";

/**
 * Subscribe to a live query; returns the current replica, or
 * undefined until the first snapshot arrives. Re-subscribes when the
 * client, query, or (JSON-serialised) args change.
 */
export function useLive<T = unknown>(
  client: RestlessClient,
  query: string,
  args: unknown = {},
): T | undefined {
  const [data, setData] = useState<T | undefined>(undefined);
  const argsKey = JSON.stringify(args ?? {});
  useEffect(() => {
    setData(undefined);
    const sub = client.live<T>(query, JSON.parse(argsKey) as unknown, (next) => {
      setData(next);
    });
    const current = sub.get();
    if (current !== undefined) setData(current);
    return () => sub.unsubscribe();
  }, [client, query, argsKey]);

  return data;
}

export default useLive;
