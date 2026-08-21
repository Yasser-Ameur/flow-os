# FlowOS frontend design contract

## Direction

FlowOS is a dense, calm infrastructure control plane. The interface uses graphite surfaces, restrained mint status color, crisp hairlines, and operational language. Effects are reserved for meaning: BorderBeam marks an active execution stream, ThinkingOrb appears only during genuine loading or running states, and CanvasUI's ParticleReveal is isolated to the auth story with a plain-DOM fallback.

## Foundations

- **Typography:** Manrope Variable for interface text and JetBrains Mono Variable for identifiers, event data, versions, and shortcuts.
- **Color:** `#080b0b` canvas, `#111615` surface, `#f4f7f6` primary ink, `#aebbb7` secondary ink, `#879590` tertiary ink, and `#94f7c7` action/status mint. Tertiary ink retains AA contrast on the darkest supported surface. Amber and red are reserved for attention and failure/destructive states.
- **Shape:** 6–12px radii for controls and surfaces, with 7–10px the common range. Pills and circular status marks are the only fully rounded elements. Cards are used only for grouped operational surfaces, not every block.
- **Density:** 32px controls, 52–58px rows, compact uppercase metadata, and a 244px desktop navigation rail.
- **Elevation:** Hairline borders establish hierarchy; shadows are used for floating dialogs, selected workflow nodes, and mobile drawers.

## Components and behavior

- Navigation keeps environment, runtime health, location, and user identity visible.
- Registry pages pair honest live counts with searchable or filterable tables.
- The editor prioritizes workflow identity, deployment/version context, dirty state, Run, and Save. Its palette is searchable and grouped by registry category; the inspector is secondary. Both panels are accessible as mobile overlays.
- Workflow nodes expose semantic input/output ports, type-specific icon and color, configuration count, validation readiness, and selection state. Running and terminal visual states are supported for a future runtime feed, but the editor shows only manifest/config facts it actually has.
- Execution detail fetches the exact workflow version available for the run, maps streamed and snapshot evidence onto a read-only graph, and scopes event/output/error evidence through node selection. Runtime green means an observed `node.succeeded`; unobserved nodes remain neutral. Snapshot failures still identify their node when no events replay. Restrained animation appears only while the stream is active.
- Empty, error, disabled, hover, focus, loading, and responsive states are defined across the shared primitives.

## Accessibility

All interactive controls retain visible keyboard focus, icon-only buttons have labels, and contrast targets dark operational use. Motion uses opacity/transform where possible and collapses under `prefers-reduced-motion`. Mobile navigation and editor panels avoid viewport-level horizontal overflow at 390px.
