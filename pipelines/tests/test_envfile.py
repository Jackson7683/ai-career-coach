from pipelines.envfile import load_env_files, parse_env_file


def test_parse_env_file(tmp_path):
    p = tmp_path / ".env"
    p.write_text('# c\n\nA=1\nexport B="two words"\nC=\'x#y\'\nD=val # note\nE=\nnot a line\n')
    assert parse_env_file(p) == {"A": "1", "B": "two words", "C": "x#y", "D": "val", "E": ""}


def test_env_local_wins_and_shell_wins_over_both(tmp_path):
    (tmp_path / ".env").write_text("KEY=from_env\nONLY_ENV=1\nSHELL=file\nBLANK_LOCAL=keep\n")
    (tmp_path / ".env.local").write_text("KEY=from_local\nBLANK_LOCAL=\n")
    environ = {"SHELL": "shell"}
    read = load_env_files(tmp_path, environ)
    assert [p.name for p in read] == [".env", ".env.local"]
    assert environ == {"SHELL": "shell", "KEY": "from_local", "ONLY_ENV": "1", "BLANK_LOCAL": "keep"}


def test_missing_files_are_fine(tmp_path):
    environ: dict[str, str] = {}
    assert load_env_files(tmp_path, environ) == [] and environ == {}
