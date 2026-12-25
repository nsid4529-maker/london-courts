# London courts

Free padel, badminton, squash, cricket and football slots in London, in one small file that is rebuilt every hour.

`build.py` reads the operators' own [OpenActive](https://openactive.io/) feeds, keeps the London venues listed in
`venues.json`, and writes `slots.json` to the `data` branch. It needs only Python's standard library:

    python3 build.py out

## The file

- `facilities`: the feed address of each court or pitch.
- `sources`: for each operator, `slots` as rows in the order given by `columns`, `checked` (when it was read), and
  `next` (the feed address to read on from).

Times are seconds since 1970. `facility` is a position in `facilities`. `price` is in pounds, and is null when the
operator gives none. Only slots in the next 30 days are included.

The file can be an hour old or more, so don't show it as live on its own. Load it, then follow each `next` address to
get every change since.

## Credits

The data is published by the operators under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Each entry in
`venues.json` and `slots.json` has a `credit` link to its publisher. We picked out the London venues and the five
sports, and changed the layout.
