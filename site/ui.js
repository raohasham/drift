const field = document.querySelector("input");
const panel = document.querySelector(".results");
function search() {
  const phrase = field.value.toLowerCase().trim();
  panel.hidden = !phrase;
  panel.replaceChildren();
  for (const entry of entries.filter((item) =>
    (item.page + " " + item.label).toLowerCase().includes(phrase),
  )) {
    const link = document.createElement("a");
    link.href = entry.href;
    link.textContent = entry.page + " · " + entry.label;
    panel.append(link);
  }
  if (!panel.childElementCount) panel.textContent = "No matching sections";
}
field.addEventListener("input", search);
field.addEventListener("focus", search);
document.addEventListener("click", (e) => {
  if (e.target !== field) panel.hidden = true;
});
document.addEventListener("keydown", (event) => {
  if (event.key === "Escape") {
    field.blur();
    panel.hidden = true;
  }
  if (event.key === "/" && event.target !== field) {
    event.preventDefault();
    field.focus();
  }
});
for (const block of document.querySelectorAll("pre")) {
  const button = document.createElement("button");
  button.textContent = "Copy";
  button.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(
        block.querySelector("code").textContent,
      );
      button.textContent = "Copied";
    } catch {
      button.textContent = "Select manually";
    }
    setTimeout(() => (button.textContent = "Copy"), 1400);
  });
  block.prepend(button);
}
