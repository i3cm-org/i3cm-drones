# 0001 — Tools run unmodified in their official images, driven by an implanted runner

- Status: accepted
- Date: 2026-11-28

## Context

Text recognition and conversion need large third-party tools: OCRmyPDF with Tesseract, docling,
LibreOffice. Each has an official container image that its project builds, tests and updates. The
drone must run these tools on documents, collect their output and stay small. A drone often runs
next to other tenants' work, so it must not get rights over the container host.

## Decision

1. Every tool runs in its project's official image, unchanged. No custom tool images are built.
2. A small static program, `i3cm-runner`, is mounted read-only into the tool container and set as
   its entrypoint. It runs commands on request and moves files in and out over two ports.
3. The drone talks to the runner over the network. It never starts containers: it has no Docker
   socket, no container API and no SSH access to any host.
4. Starting and stopping containers is the job of whoever deploys the drone (a compose file or a
   container starter reading the manifest).

## Alternatives considered

- **Custom tool images with the drone inside:** every tool update would need a rebuild, a test and
  a signature of our own, and the images would drift from upstream.
- **The drone starts tool containers through the Docker socket:** the socket is root on the host;
  one parsing bug in the drone would hand over the machine.
- **SSH into a tool host:** keys to manage, a shell on the other side, and no isolation per task.
- **Tools inside the drone image:** a large image that must follow every tool's release cycle.

## Consequences

Tools are updated by changing an image version in the manifest, after a test. The runner must work
in any image: it is static, needs no shell and no libraries, and can run as PID 1. Its protocol has
no authentication (see [0002](0002-runner-without-authentication.md)). Version probes and
formats depend on what each image offers; the drone records the tool version it saw with every
result.
