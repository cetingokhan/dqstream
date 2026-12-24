# DQStream on macOS

Needs macOS 13 or newer. The archive, `amd64`, is built for Intel Macs; there is none for Apple
silicon for now, where the container image runs. Meant for trying DQStream and for development; for a server, use the container
image or the Linux archive.

Put the program where the shell finds it, in the unpacked folder:

```sh
sudo install -d /usr/local/bin
sudo install -m 0755 dqstream /usr/local/bin/dqstream
```

The program is not signed with an Apple developer certificate. If a browser downloaded the
archive, macOS refuses to start it; one downloaded with `curl` or `gh` starts. Compare its checksum
with `SHA256SUMS` first. Then this lets it start:

```sh
xattr -d com.apple.quarantine dqstream
```

Edit `pipelines.yaml`, check it and start, all in the folder that holds it:

```sh
dqstream check
dqstream
```
