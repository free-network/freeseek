---
name: screenshot-verify
description: Look at freeseek's window after a UI change and fix what looks wrong. Use after any edit to crates/app/ui/ (slint files, icons, theme) or to the Rust that fills the window's models, and when asked to polish, restyle or check the design.
---

# Screenshot verify

Tests prove the window works, not that it looks right. After a UI change, render it and look.

## 1. Render

```sh
nix develop -c scripts/screenshots.sh target/screenshots        # 1280 px wide
nix develop -c scripts/screenshots.sh target/screenshots-narrow 600   # compact (phone) layout
```

Each run writes `<out>/dark/<page>.png` and `<out>/light/<page>.png` for search, browse,
transfers, users, rooms, shares and settings. The pages show the demo data in
`crates/app/examples/screens.rs`: when you add a property, struct field or page, give it demo
data there too (a new struct field won't compile until you do), including the awkward cases:
long names, long errors, empty and full states.

## 2. Look

Open every PNG of both themes at both widths (the Read tool shows images). Check:

- **Vertical centring.** Slint top-aligns a fixed-size child in a `HorizontalLayout` row. Icons,
  avatars, pills, file tiles and icon buttons must line up with the text beside them. The
  widgets in `ui/widgets.slint` stretch an outer box and centre an inner one; a new fixed-size
  element in a row needs the same.
- **Overflow and clipping.** Nothing runs off the right edge or under another element; long
  text elides (`overflow: elide`) instead of pushing columns. At 600 px every page must fit:
  `compact` drops columns, header buttons go icon-only (`icon-only: root.compact`), wide rows of
  chips scroll.
- **Stretching.** A `Card` takes only the height it needs unless given `vertical-stretch: 1`;
  look for boxes that grew to fill empty space.
- **Columns.** A table's header titles sit over their columns: header and row use the same
  widths.
- **Both themes.** Colours come from `Theme` (`ui/theme.slint`), never hex in a page. Text stays
  readable on its background in both (body text about 4.5:1 or better), and things that must be
  told apart differ in lightness, not only in hue.
- **States.** Empty lists show their hint, disabled buttons look disabled, the selected nav item
  and the active chip stand out.

## 3. Fix and repeat

Fix the faults in the `.slint` files (or the Rust that shapes the data), render again and look
again until a pass finds nothing. Then run the UI test, since labels and models are what it
clicks and reads:

```sh
FREENET_BIN=$(command -v freenet) nix develop -c cargo test -p freeseek --test ui -- --ignored
```

Say which faults you found and fixed. Don't commit screenshots.
