# pwsh + docker CLI (with compose) for run.sh on macOS and Linux.
FROM mcr.microsoft.com/powershell:7.4-ubuntu-22.04
COPY --from=docker:29-cli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=docker:29-cli /usr/local/libexec/docker/cli-plugins/docker-compose /usr/local/libexec/docker/cli-plugins/docker-compose
