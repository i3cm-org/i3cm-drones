# The manifest: `deploy/drones.json`

`deploy/drones.json` describes each kind of drone for a container starter: which image, which
tool containers, how much data space, which secrets, how long to wait on stop, and which profiles
the drone account needs. For the rungs of the text ladder and for kinds with a fixed setup with a
module (`archive-pdf`) it also suggests the drone's `base:DroneConfig` (`droneConfig`: `worker`,
the ordered `filters`, and `settings` for the account's free settings); the drone itself reads its
filters and worker from the `base:DroneConfig` in the core, never from the manifest. The job settings (mode, operations, done status, attempts) from the account's
free settings, everything else (rates, runners) from flags (see
[../developer/drone-modes.md](../developer/drone-modes.md#configuration-from-the-core)).

## Format

```json
{
  "format": 2,
  "drones": {
    "<kind>": {
      "image": "ghcr.io/i3cm-org/i3cm-drone",
      "size": "S",
      "tools": [{"name": "ocrmypdf", "image": "docker.io/jbarlow83/ocrmypdf", "version": "v17.14.2", "size": "L"}],
      "data": "required",
      "dataMb": 1024,
      "secrets": ["smtp-credentials"],
      "stopGrace": 300,
      "profiles": ["dms:renderer"],
      "droneConfig": {"worker": "docling", "filters": ["dms:needsMdDocling", "dms:needsMdDoclingAfter", "dms:needsMdDoclingBacklog"]},
      "egressDynamic": [{"port": 465, "max": 20}]
    }
  }
}
```

| Field | Meaning |
|---|---|
| `format` | 2; provisional until the container starter's schema is fixed |
| `image` | the drone image, without tag or digest |
| `size` | a size class of the drone container (`S`, `M`, `L`); the starter maps it to resources |
| `tools` | tool containers to start next to the drone: `name` (as the worker calls it), `image`, tested `version`, `size` |
| `data` | `required`: the drone needs its own data volume, mounted at `/data` |
| `dataMb` | the size of that volume in MiB |
| `secrets` | names of secrets the deployment must provide, each written as a file |
| `stopGrace` | seconds to wait after SIGTERM; the drone releases its locks and ends within 5 s, so anything from 5 s on is an upper bound |
| `profiles` | profiles for the drone account (see [../tenant-admin/README.md](../tenant-admin/README.md)) |
| `droneConfig` | the suggested `base:DroneConfig` of the kind: `worker` and `filters` in their order of priority (the core mode works through them in that order); `settings`, where given, for the account's free settings (see [../tenant-admin/README.md](../tenant-admin/README.md#configuring-a-drone)) |
| `egressDynamic` | a frame for egress whose names are data: a port and the most names; the names are granted per deployment |

There is no `ocrmypdf` kind: dms has no OCR stage on its ladder; images and scans go to docling.
The manifest names no digests. A starter takes digests from its own signed list.

## Kinds

| Kind | Size | Tools | `dataMb` | `stopGrace` | Profiles | Extras |
|---|---|---|---|---|---|---|
| `textlayer` | S | ocrmypdf (M) | 1024 | 120 | `dms:renderer` | filter `dms:needsMdTextLayer` |
| `docling` | S | docling (L) | 1024 | 600 | `dms:renderer` | filters `dms:needsMdDocling`, `dms:needsMdDoclingAfter`, `dms:needsMdDoclingBacklog` |
| `convert` | S | soffice (L) | 1024 | 300 | `dms:renderer` | filter `dms:needsMdConvert` |
| `text` | M | none | 512 | 60 | `dms:renderer` | filter `dms:needsMdText` |
| `unpack` | L | none | 61440 | 120 | `dms:unpacker` | filter `dms:unpack`; settings `mode: unpack`, `unpackContract: part` (dms 0.7.0-alpha.1 or later) |
| `einvoice` | M | none | 256 | 60 | none: give its rights with a room (see below) | filter `dms:einvoice`; settings `mode: einvoice` (dms 0.7.0-alpha.15 or later); `einvoiceDataType` to write the invoice data |
| `tnef` | L | none | 1024 | 120 | `mail:tnefReader` | |
| `tnef-order` | L | none | 1024 | 120 | `mail:tnefReader` | mail's order contract: filter `mail:readyToTnef`; events `mail:needsTnef`; ops `mail:tnefJob` / `mail:addTnefParts`; failures to the kernel (`mail:TnefOrder`) |
| `smtp` | S | none | 256 | 120 | `mail:dispatcher` | secret `smtp-credentials`; dynamic egress on 465, at most 20 names |
| `smtp-order` | S | none | 256 | 120 | `mail-smtp:dispatcher` | the order contract of mail 0.16 and later: filter `mail:readyToSend`; events `mail:needsSend`; ops `mail:sendJob` / `mail:beginAttempt` / `mail:recordAttempt`; failures to the kernel (`mail:SendOrder`); secret `smtp-credentials`; dynamic egress on 465 and 993 (the copy in the IMAP sent folder), at most 20 names each |
| `archive-pdf` | M | soffice (L) | 1024 | 300 | `mail:archiver` | filter `mail:readyToArchive`; settings for mail's archive tasks |
| `archive-pdf-order` | M | soffice (L) | 1024 | 300 | `mail:archiver` | mail's order contract: filter `mail:readyToArchive`; events `mail:needsArchivePdf`; ops `mail:archiveJob` / `mail:storeArchivePdf`; failures to the kernel (`mail:ArchiveOrder`); `mail.no_content` final |
| `archive-pdf-stock` | M | soffice (L) | 1024 | 300 | `mail:archiver` | as `archive-pdf-order` for mails frozen before their PDF was made: filter (and events) `mail:needsArchiveStock`; failures to the kernel (`mail:ArchivePdf`) |
| `massmail-prepare` | S | none | none | 60 | `massmail:preparer` | filter `massmail:readyToPrepare`; events `massmail:needsPrepare`; `--worker op` with `massmail:stepPrepare` / `massmail:failPrepare`; closed: `massmail.not_preparing`, `massmail.not_a_mailing`; failed at once: `massmail.bad_list`, `massmail.changed` |
| `mail-cut` | L | none | 4096 | 300 | `mail:cutter` | filter `mail:readyToCut`; events `mail:needsCut`; ops `mail:cutJob` / `mail:cutMail` / `mail:failCut`; at most 3 attempts (`cutTries`) |
| `mail-recheck` | L | none | 4096 | 120 | `mail:cutter` | filter `mail:readyToRecheck`; events `mail:needsRecheck`; ops `mail:recheckJob` / `mail:recheckMail` / `mail:failRecheck`; reads only; the module counts the tries |
| `mail-cut-order` | L | none | 4096 | 300 | `mail:cutter` | mail's order contract: as `mail-cut`, failures to the kernel (`mail:CutRecord`), `mail:failCut` for restarts only; the kernel counts |
| `mail-recheck-order` | L | none | 4096 | 120 | `mail:cutter` | mail's order contract: as `mail-recheck` without a fail operation; failures to the kernel (`mail:RecheckOrder`); `mail.no_content` final |
| `mail-recheck-stock` | L | none | 4096 | 120 | `mail:cutter` | as `mail-recheck-order` for re-checks of frozen mails: filter (and events) `mail:needsRecheckStock`; failures to the kernel (`mail:Recheck`) |

The `-order` and `-stock` kinds speak mail's order contract (work as orders on the object, failed
attempts to the kernel, kernel 0.13.0 or later); the kinds without the suffix keep the earlier
contract for one release. Run one or the other per tenant, matching the mail version. The stock kinds are needed only while mails frozen before remain.

The `unpack` drone reads every archive in a child process. With the contract `part` (the
manifest's suggestion, for dms 0.7.0-alpha.1 or later) the operator sets the limits per package
(`unpackDiskGiB` 50, `unpackFiles` 100000, `unpackMemoryMiB` 4096, `unpackCpuMinutes` 60,
`unpackMaxEntryGiB` 8, `unpackGroupMiB` 2048 by default, see [configuration.md](configuration.md#unpack-mode)): the data volume of 60 GiB holds
the default disk limit of 50 GiB; `unpackMemoryMiB` limits the
child's address space (what it may map, more than it uses); give the container memory for what
the child really uses besides the drone itself (an OOM kill of the child counts as an attempt
without `final`). Against dms 0.6 set `unpackContract: record` and the
filter `dms:needsUnpack`: then the child is limited to 2 GiB of address space (a 7z may take up to
about 1.3 GiB: the four decoders of one block, each with a dictionary of up to 256 MiB plus its
buffers, and the header). Upgrade dms to 0.7.0 before the drone takes this manifest's
suggestion, and pause the unpacker while `dms:upgradeStock` runs.

The `einvoice` drone reads e-invoices (XRechnung, ZUGFeRD, Factur-X) in the drone itself, with
no tool. dms gives it work only for channels with `einvoiceDetection` switched on. Set
`einvoiceDataType` to `procurement:EInvoiceData` once the procurement module offers that type,
and give the drone's account `create` and `delete` on it (profile
`procurement:einvoiceWriter`, at the same rooms as the e-invoice reading profile); until then
leave it empty, and the drone only records the outcome in dms.

**The e-invoice reading rights work only with a room.** An e-invoice profile given with the account
(`POST /v1/drones … profiles`) or assigned at the root grants nothing, because the core applies
such an assignment in the rooms the profile itself names, and the dms profiles for e-invoices name
none. Create the account without a dms profile, then either:

- give it the e-invoice seat at the room of each channel it reads: `einvoiceProcessor` from dms
  0.8.0-alpha.5 on (up to 0.8.0-alpha.4 named `einvoice`; the update of dms moves the holders of
  the old seat over), or
- assign `dms:readsEInvoices` (dms 0.8) or `dms:einvoiceReader` (dms 0.7) with an explicit room:
  the module room `dms` (every channel dms created, not the ones taken over) or a channel room.

A document the account may not write (it lies in a room without the seat or profile besides one
with it; for the `unpack` drone, without `dms:unpacker`) is refused for that document only: it rests 10 minutes and the log names the missing
rights each time it comes again. The `einvoice` and `unpack` drones stop only after 20 different
documents refused so in a row since the last success; so a room without the rights that holds 20 or
more pending documents still stops the drone, and with fewer the missing right shows only in the
log.

Under dms 0.8 `dms:einvoiceReader` is deprecated, do not assign it. dms 0.8.0-alpha.5 and later
still declare it, and existing assignments keep their rights until converted: the update of dms
converts each assignment a person made (one room) into the seat `einvoiceProcessor` at a channel's
room, or into `dms:readsEInvoices` at the same room elsewhere. The manifest therefore names no
profile for `einvoice`.

`archive-pdf` runs the worker component `workers/archive-pdf` (`worker:archive-pdf` in job mode);
the other kinds use built-in workers or executors (see
[../developer/drone-modes.md](../developer/drone-modes.md)).

## Tested tool images

| Tool | Image | Version | Digest |
|---|---|---|---|
| ocrmypdf | `docker.io/jbarlow83/ocrmypdf` | v17.14.2 | `sha256:33dd0f1eebad5d54dad042f30bd700ca3e4bb48e8ff7386126b82b7031dc18ed` |
| docling | `ghcr.io/docling-project/docling-serve-cpu` | v1.40.0 | `sha256:b41479e52136ae0d0d9aeb1fa68fcb49f022393b3b6472a080c3d7359c7052b6` |
| soffice | `docker.io/collabora/code` | 26.04.6.2.1 | `sha256:a2f5d4e88addd46033d8440f7a13b82f7e6fe444bf8c6b5a3eadc789f0b5342b` |

The tool images are the projects' official images, unchanged. The drone drives them through the
runner (see [README.md](README.md#a-drone-with-a-tool-step-by-step)).

## Secrets as files

* Each name under `secrets` is written by the starter as a file `/run/secrets/secret.<name>`,
  readable by the drone's user 10001 and by no group or others.
* `smtp` and `smtp-order`: the secrets file described in [importers.md](importers.md#secrets-files), passed as
  `--secrets /run/secrets/secret.smtp-credentials`.
* The drone's token is not declared here: every drone has one, as a file for `--token-file`
  (see [tokens.md](tokens.md)).
* The public keys of signed worker packages are not secret and not declared. The starter adds them
  to every drone as `/run/secrets/trusted-keys` (owned by root or the drone's user, not writable by
  group or others), which the drone reads by default.
