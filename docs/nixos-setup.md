# NixOS Setup Guide for `deardev`

## 1. Install `deardev`

Build and install the single static-friendly binary (zero CGO required):

```bash
go build -o ~/.local/bin/deardev ./cmd/deardev
```

Verify your local setup:

```bash
deardev doctor
```

## 2. `systemd --user` Service

Save as `~/.config/systemd/user/deardev.service` (or configure via Home Manager `systemd.user.services.deardev`):

```ini
[Unit]
Description=deardev AI coding workflow daemon
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=%h/.local/bin/deardev daemon
Restart=on-failure
RestartSec=5s
Environment=PATH=%h/.local/bin:%h/.local/share/npm/bin:%h/.opencode/bin:/etc/profiles/per-user/%u/bin:/run/current-system/sw/bin

[Install]
WantedBy=default.target
```

Enable and start:

```bash
systemctl --user daemon-reload
systemctl --user enable --now deardev.service
journalctl --user -u deardev.service -f
```

## 3. Minimal Polkit Rule for Remote `systemctl poweroff` (NixOS)

When `deardev daemon` triggers `systemctl poweroff` from a background user service or Matrix command (without an active local console focus), polkit may otherwise deny power-off. Add this minimal rule to your NixOS configuration (replace `"cc"` with your username):

```nix
security.polkit.extraConfig = ''
  polkit.addRule(function(action, subject) {
    if ((action.id == "org.freedesktop.login1.power-off" ||
         action.id == "org.freedesktop.login1.power-off-multiple-sessions") &&
        subject.user == "cc") {
      return polkit.Result.YES;
    }
  });
'';
```

This grants only power-off permission to your user without adding `sudo` privileges.
