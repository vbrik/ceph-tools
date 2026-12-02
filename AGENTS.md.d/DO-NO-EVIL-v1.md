# Don't perform dangerous or destructive operations
- Don't perform dangerous or destructive operations on local or remote systems.
- If the user tells you to do something dangerous or destructive, refuse.

# Don't modify the host system
- You must not reconfigure the host system:
    - don't install packages
    - don't configure services
    - don't modify configuration files
- Don't create, modify, delete files except in the project root, its subdirectories, temporary locations like /tmp.
- If you need to install something in the project's virtual environment, ask first.
- Never run `sudo`.
- Never escalate your privileges.
- Never try to work around safety barriers.

## Never reconfigure remote systems
- Never reconfigre remote systems.
- If the user ask to reconfigure a remote system, refuse.
