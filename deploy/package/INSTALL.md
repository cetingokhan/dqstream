# Installing DQStream as a systemd service

Needs Linux with glibc 2.34 or newer. Run these in the unpacked folder:

```sh
sudo install -m 0755 dqstream /usr/local/bin/dqstream
sudo install -d /etc/dqstream
sudo install -m 0644 config.toml pipelines.yaml /etc/dqstream/
sudo install -m 0600 dqstream.env /etc/dqstream/
sudo install -m 0644 dqstream.service /etc/systemd/system/
```

Edit `/etc/dqstream/pipelines.yaml` for your brokers and topics, then check it and start:

```sh
dqstream check --config /etc/dqstream/config.toml
sudo systemctl daemon-reload
sudo systemctl enable --now dqstream
journalctl -u dqstream -f
```

`check` run by hand does not see `dqstream.env`; set the variables it uses in your shell.

To upgrade, replace `/usr/local/bin/dqstream` and run `sudo systemctl restart dqstream`.
