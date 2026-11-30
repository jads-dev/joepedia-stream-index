A script that generates wiki content for [the Joepedia stream index][stream-index] using the data from [Falco's spreadsheet][data].

The project is configured with [uv][uv] - run with `uv run --env-file .env update-wiki`,
or without the env file if you would rather pass your secrets in another way.

You can run it in a container with `docker compose run --rm update_wiki`, by
default this also loads secrets from the environment.

The script was initially written by JayUplink.

[stream-index]: https://wiki.jads.stream/wiki/Stream_Index
[data]: https://docs.google.com/spreadsheets/d/1ITQm2xYrVj7sycFsjwPSe8bbCFu3OJmPSGtzm3ZImRE
[uv]: https://docs.astral.sh/uv/
