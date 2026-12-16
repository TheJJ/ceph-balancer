#!/usr/bin/python3
# The `ceph` CLI of the image (installed as /usr/local/bin/ceph, ahead of /usr/bin/ceph in PATH): the upstream CLI,
# except that commands of the mgr (pg dump, osd df, ...) go to the mon, which checks them against the client's mon
# caps and proxies them to the active mgr. The upstream CLI sends them to the mgr itself, which needs the mgr map,
# and the mon hands out the mgr map only with `allow service mon r`: that cap also allows `config dump`, which shows
# every secret in the mon config database. Without the mgr map client.balancer needs no mgr caps and no mon service cap.
import os
import runpy
import sys

import ceph_argparse

_send_command = ceph_argparse.send_command


def send_command(cluster, target=('mon', ''), *args, **kwargs):
    if target[0] == 'mon-mgr':  # ceph_argparse's target for commands flagged MGR
        target = ('mon', '')
    return _send_command(cluster, target, *args, **kwargs)


ceph_argparse.send_command = send_command


def upstream_cli():
    """The upstream ceph script: /usr/bin/ceph where that is the Python script (EL images), else the script the Nix
    wrapper /usr/bin/ceph execs, which sits next to ceph_argparse's prefix (<ceph>/bin/.ceph-wrapped)."""
    prefix = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.realpath(ceph_argparse.__file__)))))
    for path in ('/usr/bin/ceph', os.path.join(prefix, 'bin', '.ceph-wrapped')):
        with open(path, 'rb') as f:
            if b'python' in f.readline():
                return path
    sys.exit('error: ceph: no Python ceph script found')


sys.argv[0] = '/usr/bin/ceph'
runpy.run_path(upstream_cli(), run_name='__main__')
