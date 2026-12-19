"""House fork: conditional rename, move and delete (the *_if RPCs)."""
import json

import pytest
from pysearpc import SearpcError
from seaserv import seafile_api as api
from seaserv.api import precondition_failure

from tests.config import USER

ZERO = '0' * 40


def _write(repo_id, name, content, tmp_path, parent='/'):
    p = tmp_path / ('src-' + name)
    p.write_text(content)
    if api.get_file_id_by_path(repo_id, parent.rstrip('/') + '/' + name):
        api.put_file(repo_id, str(p), parent, name, USER, None)
    else:
        api.post_file(repo_id, str(p), parent, name, USER)
    return api.get_file_id_by_path(repo_id, parent.rstrip('/') + '/' + name)


def _fails(fn):
    with pytest.raises(SearpcError) as e:
        fn()
    info = precondition_failure(e.value)
    assert info is not None, e.value.msg
    return info


def test_rename_and_delete(repo, tmp_path):
    v1 = _write(repo.id, 'a.txt', 'one', tmp_path)
    v2 = _write(repo.id, 'a.txt', 'two', tmp_path)
    assert v1 != v2

    info = _fails(lambda: api.rename_file(repo.id, '/', 'a.txt', 'b.txt', USER,
                                          preconditions=[{'path': '/a.txt', 'id': v1}]))
    assert info == {'path': '/a.txt', 'expected_id': v1, 'current_id': v2}
    assert api.get_file_id_by_path(repo.id, '/a.txt') == v2

    assert api.rename_file(repo.id, '/', 'a.txt', 'b.txt', USER,
                           preconditions=[{'path': '/a.txt', 'id': v2}]) == 0
    assert api.get_file_id_by_path(repo.id, '/b.txt') == v2

    info = _fails(lambda: api.del_file(repo.id, '/', json.dumps(['b.txt']), USER,
                                       preconditions=[{'path': '/b.txt', 'id': v1}]))
    assert info['current_id'] == v2
    assert api.get_file_id_by_path(repo.id, '/b.txt') == v2

    # A path that no longer exists: current_id is None.
    info = _fails(lambda: api.del_file(repo.id, '/', json.dumps(['b.txt']), USER,
                                       preconditions=[{'path': '/gone.txt', 'id': v1}]))
    assert info['current_id'] is None

    assert api.del_file(repo.id, '/', json.dumps(['b.txt']), USER,
                        preconditions=[{'path': '/b.txt', 'id': v2}]) == 0
    assert not api.get_file_id_by_path(repo.id, '/b.txt')


def test_folders_and_zero_id(repo, tmp_path):
    api.post_dir(repo.id, '/', 'empty', USER)
    assert api.get_dir_id_by_path(repo.id, '/empty') == ZERO
    # All zeros is a real expectation (an empty folder), not "no check".
    assert api.rename_file(repo.id, '/', 'empty', 'd', USER,
                           preconditions=[{'path': '/empty', 'id': ZERO}]) == 0
    _write(repo.id, 'in.txt', 'x', tmp_path, parent='/d')
    did = api.get_dir_id_by_path(repo.id, '/d')
    info = _fails(lambda: api.batch_del_files(repo.id, json.dumps(['/d']), USER,
                                              preconditions=[{'path': '/d/', 'id': ZERO}]))
    assert info == {'path': '/d', 'expected_id': ZERO, 'current_id': did}
    assert api.get_dir_id_by_path(repo.id, '/d') == did


def test_move_same_and_cross_repo(repo, tmp_path):
    other = api.create_repo('cond-dst', '', USER, passwd=None)
    try:
        v1 = _write(repo.id, 'm.txt', 'one', tmp_path)
        v2 = _write(repo.id, 'm.txt', 'two', tmp_path)
        api.post_dir(repo.id, '/', 'sub', USER)
        for dst in (repo.id, other):
            _fails(lambda: api.move_file(repo.id, '/', json.dumps(['m.txt']), dst,
                                         '/sub' if dst == repo.id else '/',
                                         json.dumps(['m.txt']), 0, USER, 0, 0,
                                         preconditions=[{'path': '/m.txt', 'id': v1}]))
            assert api.get_file_id_by_path(repo.id, '/m.txt') == v2
        assert not api.get_file_id_by_path(other, '/m.txt')
        # Cross-library with preconditions runs synchronously even if asked not to.
        res = api.move_file(repo.id, '/', json.dumps(['m.txt']), other, '/',
                            json.dumps(['m.txt']), 0, USER, 0, 0,
                            preconditions=[{'path': '/m.txt', 'id': v2}])
        assert res and not res.background
        assert api.get_file_id_by_path(other, '/m.txt') == v2
        assert not api.get_file_id_by_path(repo.id, '/m.txt')
    finally:
        api.remove_repo(other)


def test_bad_preconditions(repo):
    for bad in ('not json', '{}', '[{"path": "/a"}]', '[{"path": "/a", "id": "ABC"}]',
                '[{"path": "", "id": "%s"}]' % ZERO):
        with pytest.raises(SearpcError) as e:
            from seaserv import seafserv_threaded_rpc
            seafserv_threaded_rpc.del_file_if(repo.id, '/', '["x"]', USER, bad)
        assert precondition_failure(e.value) is None


def test_without_preconditions_unchanged(repo, tmp_path):
    _write(repo.id, 'u.txt', 'u', tmp_path)
    assert api.rename_file(repo.id, '/', 'u.txt', 'v.txt', USER) == 0
    assert api.rename_file(repo.id, '/', 'v.txt', 'w.txt', USER, preconditions=[]) == 0
    assert api.get_file_id_by_path(repo.id, '/w.txt')
