"""House fork: opt-in, per-library case-insensitive names (seaf-server side)."""
import json
import os

import pytest
from pysearpc import SearpcError
from seaserv import seafile_api as api
from seaserv.api import name_collision

from tests.config import USER

VECTORS = os.path.join(os.path.dirname(__file__), '..', 'case_fold_vectors.json')


def test_fold_key_vectors():
    # The Go fileserver checks the same file (casefold_test.go).
    v = json.load(open(VECTORS, encoding='utf-8'))
    for g in v['groups']:
        for n in g['same']:
            assert api.house_fold_name(n) == g['key'], (g['why'], n)
    for d in v['distinct']:
        assert api.house_fold_name(d['a']) != api.house_fold_name(d['b']), d['why']


def _names(repo_id, path='/'):
    return sorted(d.obj_name for d in api.list_dir_by_path(repo_id, path))


def test_off_by_default_and_unchanged(repo):
    assert api.get_repo_case_insensitive(repo.id) is False
    api.post_dir(repo.id, '/', 'Docs', USER)
    api.post_dir(repo.id, '/', 'docs', USER)
    assert {'Docs', 'docs'} <= set(_names(repo.id))


def test_explicit_names_refused_auto_rename_folded(repo, tmp_path):
    api.set_repo_case_insensitive(repo.id, True)
    try:
        assert api.get_repo_case_insensitive(repo.id) is True
        api.post_dir(repo.id, '/', 'Straße', USER)
        with pytest.raises(SearpcError) as e:
            api.post_dir(repo.id, '/', 'STRASSE', USER)
        assert name_collision(e.value) == {'name': 'STRASSE', 'existing': 'Straße'}

        with pytest.raises(SearpcError) as e:
            api.post_empty_file(repo.id, '/', 'strasse', USER)
        assert name_collision(e.value)['existing'] == 'Straße'

        # rename to a different case of itself is fine; onto another name is not
        api.post_empty_file(repo.id, '/', 'Note.txt', USER)
        assert api.rename_file(repo.id, '/', 'Note.txt', 'NOTE.txt', USER) == 0
        with pytest.raises(SearpcError) as e:
            api.rename_file(repo.id, '/', 'NOTE.txt', 'straße', USER)
        assert name_collision(e.value) == {'name': 'straße', 'existing': 'Straße'}

        # replace=0 uploads auto-rename with the folded compare
        p = tmp_path / 'f'
        p.write_text('x')
        api.post_file(repo.id, str(p), '/', 'note.TXT', USER)
        assert 'note (1).TXT' in _names(repo.id)

        # a move into a folder holding a case variant auto-renames
        api.post_dir(repo.id, '/', 'sub', USER)
        api.post_empty_file(repo.id, '/sub', 'NOTE.TXT', USER)
        api.move_file(repo.id, '/', json.dumps(['NOTE.txt']), repo.id, '/sub',
                      json.dumps(['NOTE.txt']), 0, USER, 0, 1)
        assert _names(repo.id, '/sub') == ['NOTE (1).txt', 'NOTE.TXT']
    finally:
        api.set_repo_case_insensitive(repo.id, False)
    assert api.get_repo_case_insensitive(repo.id) is False
