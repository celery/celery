import logging
import socket
from logging.handlers import DatagramHandler, SocketHandler, SysLogHandler

import pytest

from celery.utils.log import iter_open_logger_fds


@pytest.fixture
def loggers(monkeypatch):
    root = logging.getLogger()
    named = logging.Logger('socket-logging')
    monkeypatch.setattr(root, 'handlers', [])
    monkeypatch.setattr(logging.Logger.manager, 'loggerDict', {
        named.name: named,
        'placeholder': logging.PlaceHolder(named),
    })
    return root, named


@pytest.fixture(params=[SysLogHandler, DatagramHandler, SocketHandler])
def socket_handler(request):
    if request.param is SysLogHandler:
        handler = request.param(address=('127.0.0.1', 9))
        sock = handler.socket
    else:
        handler = request.param('127.0.0.1', 9)
        # Use real sockets without depending on a listening service.
        socktype = socket.SOCK_DGRAM if request.param is DatagramHandler else socket.SOCK_STREAM
        handler.sock = sock = socket.socket(socket.AF_INET, socktype)
    try:
        yield handler, sock
    finally:
        handler.close()


class test_iter_open_logger_fds:

    def test_stream_and_shared_handlers(self, loggers, tmp_path):
        root, named = loggers
        handler = logging.FileHandler(tmp_path / 'worker.log')
        try:
            root.handlers = [handler, logging.NullHandler()]
            named.handlers = [handler]
            assert list(iter_open_logger_fds()) == [handler.stream]
        finally:
            handler.close()

    @pytest.mark.parametrize('logger_index', [0, 1], ids=['root', 'named'])
    def test_socket_handler(self, loggers, socket_handler, logger_index):
        handler, sock = socket_handler
        loggers[logger_index].handlers = [handler]
        assert list(iter_open_logger_fds()).count(sock) == 1

    def test_shared_socket_handler(self, loggers, socket_handler):
        handler, sock = socket_handler
        for logger in loggers:
            logger.handlers = [handler]
        assert list(iter_open_logger_fds()) == [sock]

    def test_closed_socket(self, loggers, socket_handler):
        handler, sock = socket_handler
        loggers[0].handlers = [handler]
        sock.close()
        assert list(iter_open_logger_fds()) == []

    @pytest.mark.parametrize('handler_cls', [DatagramHandler, SocketHandler])
    def test_lazy_socket(self, loggers, handler_cls, tmp_path):
        handler = handler_cls('127.0.0.1', 9)
        stream_handler = logging.FileHandler(tmp_path / 'worker.log')
        loggers[0].handlers = [handler, stream_handler]
        try:
            assert list(iter_open_logger_fds()) == [stream_handler.stream]
            handler.sock = socket.socket()
            assert list(iter_open_logger_fds()) == [handler.sock, stream_handler.stream]
        finally:
            handler.close()
            stream_handler.close()

    def test_absent_syslog_socket(self, loggers):
        handler = SysLogHandler(address=('127.0.0.1', 9))
        handler.close()
        handler.socket = None
        loggers[0].handlers = [handler]
        assert list(iter_open_logger_fds()) == []
