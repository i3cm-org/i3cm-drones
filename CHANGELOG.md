# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/) (before 1.0, a minor version may break).

The 0.1 line works with kernel 0.11; 0.2 and later need kernel 0.12.

## [0.1.7] - 2026-12-08

### Fixed

- A `poor` result whose texts dms refuses with `dms.render_payload_without_ok` is sent again
  without texts and images, as already done for `dms.poor_not_final` and `dms.bad_param`.
  Before, the drone took the same object again and again, and the images it uploaded each time
  stayed open until the core's limit of open uploads stopped every drone of the account.

## [0.1.6] - 2026-12-08

### Added

- `--stage docling|ocr|convert|text` (core mode): the results are reported to `dms:render` as
  that stage instead of the worker's own, the `skipped` of an oversized content included; `tool`
  stays the worker's. Any other value stops the drone at start (exit code 2). With
  `--worker docling --stage ocr` docling takes the OCR filters in place of OCRmyPDF.
  Use it only with the OCR filters (`@dms:needsMdOcrFirst`, `@dms:needsMdOcr`); tested with
  dms 0.4.3.
- `docling` takes images (`tif`, `tiff`, `jpg`, `jpeg`, `png`, `webp`, `bmp`, `gif`) with
  `--from image`, staged under their own extension; before, they were `skipped`.

### Changed

- Whether a `poor` result carries its text follows the stage reported, no longer the worker: as
  stage `ocr` a `poor` PDF goes without text and images (it climbs on to the docling stage), a
  `poor` image keeps them. Without `--stage` nothing changes.

## [0.1.5]

- SMTP: one lane per mailbox with bounded connections; a lane survives a panic.

## [0.1.4]

- SMTP: each mailbox is paced by its send rate, down to one per minute; `--smtp-rate-max`.

## [0.1.3]

- `convert`: HTML from LibreOffice above 32 MiB is skipped, not fetched.

## [0.1.2]

- HTML beyond the limits of the text library is skipped, not failed; plain Markdown and HTML to
  Markdown from the shared text library.

## [0.1.1]

- Unpacker: an archive whose parts could not be finished is skipped; the last, minimal finish
  also after a skipped one.

## [0.1.0]

- First release: the drone frame (core, files and job modes), the workers (`ocrmypdf`,
  `docling`, `convert`, `text`, `textlayer`, worker components), TNEF and archive unpacking in a
  limited child process, the scan and IMAP importers.

[0.1.7]: https://github.com/i3cm-org/i3cm-drones/compare/v0.1.6...v0.1.7
[0.1.6]: https://github.com/i3cm-org/i3cm-drones/compare/v0.1.5...v0.1.6
[0.1.5]: https://github.com/i3cm-org/i3cm-drones/compare/v0.1.4...v0.1.5
[0.1.4]: https://github.com/i3cm-org/i3cm-drones/compare/v0.1.3...v0.1.4
[0.1.3]: https://github.com/i3cm-org/i3cm-drones/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/i3cm-org/i3cm-drones/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/i3cm-org/i3cm-drones/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/i3cm-org/i3cm-drones/releases/tag/v0.1.0
