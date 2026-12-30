export function sectionId(title: string) {
  return `guide-${title
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-|-$/g, "")}`;
}

export function guideSections(markdown: string) {
  let fenced = false;
  return markdown.split("\n").flatMap((line) => {
    if (line.startsWith("```")) {
      fenced = !fenced;
      return [];
    }
    if (fenced || !line.startsWith("## ")) return [];
    const title = line.slice(3).replace(/[*`]/g, "");
    return [{ title, id: sectionId(title) }];
  });
}
