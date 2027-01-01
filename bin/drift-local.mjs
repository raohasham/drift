#!/usr/bin/env node
import { inspectFile, copyVerifiedFile } from "../dist/index.js";
const [mode, source, destination, ...rest] = process.argv.slice(2);
try {
  if (
    !source ||
    rest.length ||
    !(
      (mode === "check" && !destination) ||
      (["backup", "restore"].includes(mode) && destination)
    )
  )
    throw Error(
      "Usage: drift-local check FILE | drift-local backup SOURCE NEW_FILE | drift-local restore BACKUP NEW_FILE",
    );
  const result =
    mode === "check"
      ? inspectFile(source)
      : await copyVerifiedFile(source, destination);
  console.log(JSON.stringify(result));
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
