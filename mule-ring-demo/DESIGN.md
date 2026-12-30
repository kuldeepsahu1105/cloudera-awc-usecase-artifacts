# Investigator workbench design

The app extends the existing Axon guide's navy/light identity for an **Operate**
surface: investigators scan payment activity, inspect graph evidence and review
case drafts. Service truth and source provenance take priority over decoration.

- Navy navigation (`#172439`) and cool light workspace (`#f4f6fa`), white data
  surfaces, orange primary actions (`#b94010`), blue account/link data.
- System UI typography; 28px desktop page heading, 14–16px section headings,
  compact tables with tabular numeric alignment. Monospace is reserved for IDs,
  configuration and evidence JSON.
- Amber indicates setup limitations/dummy provenance, green indicates recorded
  verification or approval, red indicates actionable failures. Text labels carry
  every status independently of color.
- Persistent navigation → service-readiness banner → real consumed-event counts
  → explicitly sourced graph/charts → view-only table → detection queue.
- Search/filter/sort/select/pagination alter only the visible table. Publishing
  always sends the full staged batch. Empty streams never display sample alerts.
- Graph analysis is a core case-drafting dependency; the drawing is a bounded
  view, never an implied full graph. Provider and limits remain visible.
- Navigation has an explicit expand/collapse control. Narrow screens begin
  collapsed; expanding opens the full pane without shrinking the workspace.
  At tablet widths analytics stack. At narrow widths metrics use two columns and
  table overflow stays inside the table container, not the page.
- Keyboard focus is visible, icon-only controls have accessible names, loading
  and disabled states are explicit, and reduced-motion preferences are respected.
- Setup documentation is available from the repository and the app's connections
  view. Credentials are never represented as frontend configuration.
