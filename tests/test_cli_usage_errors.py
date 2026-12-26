from __future__ import annotations

import pytest

from loopx.cli import main


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["usage-ping", "status", "--context", "synthetic"], "other actions take no context"),
        (["slash-commands", "--inspect"], "--inspect requires exactly --surface pi"),
        (["slash-commands", "--inspect", "--surface", "pi", "--dry-run"], "cannot be combined with --dry-run"),
    ],
)
def test_invalid_option_combinations_are_usage_errors(argv, message, capsys):
    try:
        code = main(argv)
    except SystemExit as exc:
        code = exc.code
    assert code == 2
    assert message in capsys.readouterr().err
