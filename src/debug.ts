interface Status {
  state: string;
  cursor: string;
  pending: number;
  conflicts: number;
  error?: string | undefined;
}

export function monitor(
  client: { $drift: { status(): Status } },
  output: NodeJS.WriteStream = process.stderr,
) {
  if (!output.isTTY) throw Error("Drift monitor requires a terminal");
  const history: number[] = [];
  const render = () => {
    const { state, cursor, pending, conflicts, error } = client.$drift.status();
    history.push(pending);
    if (history.length > 32) history.shift();
    const peak = Math.max(1, ...history);
    const chart = history
      .map((count) => "▁▂▃▄▅▆▇█"[Math.round((7 * count) / peak)])
      .join("")
      .padStart(32, " ");
    const color = state === "online" ? 32 : 33;
    const lines = [
      `\x1b[1mDRIFT   \x1b[${color}m● ${state.toUpperCase()}\x1b[0m`,
      `Cursor  ${cursor}    Pending  ${pending}    Conflicts  ${conflicts}`,
      `Queue   \x1b[36m${chart}\x1b[0m  peak ${peak === 1 && !history.includes(1) ? 0 : peak}`,
      error?.replace(/[\x00-\x1f\x7f]/g, " ").slice(0, 50) ?? "",
    ];
    output.write(
      "\r" + lines.map((line) => "\x1b[2K" + line).join("\n") + "\x1b[3A\r",
    );
  };
  render();
  const timer = setInterval(render, 500);
  timer.unref();
  return () => {
    clearInterval(timer);
    output.write("\x1b[3B\n");
  };
}
