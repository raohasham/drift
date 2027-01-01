import { drift } from "../dist/index.js";

const app = "workspace";
const file = process.argv[2] ?? "field-notes.sqlite";
const options = { file, identity: "researcher-1", collections: ["notes"] };
const local = await drift.connectWorker(app, { ...options, url: "" });
let mutation;
try {
  const observation = await local.notes.insert({
    subject: "Water sample",
    location: "Station 3",
    status: "pending",
  });
  mutation = observation.mutationId;
  console.log("Saved offline", observation.id, mutation);
} finally {
  await local.$drift.close();
}
const reopened = await drift.connectWorker(app, options);
try {
  const result = await reopened.notes
    .where({ status: "pending" })
    .page({ limit: 10 });
  console.log("After reopening", result.rows);
  if (process.env.DRIFT_URL)
    console.log("Service decision", await reopened.$drift.confirm(mutation));
} finally {
  await reopened.$drift.close();
}
