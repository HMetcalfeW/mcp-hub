# Contributing

A rule about tools or calls goes into `internal/failure`, `internal/engine` or `hub`, never only into the daemon (`internal/daemon`), so that the daemon and a program that embeds the hub cannot come to differ. The daemon moves onto the shared core step by step: when you change how it lists, classifies, decides or calls, take what you touch into the core rather than adding a second version of it.
