#!/usr/bin/env python3
"""Patch OpenWebRX's WebSocket cleanup so normal disconnects are not errors.

OpenWebRX v1.2.2 logs a full ERROR traceback ("OSError while writing data" or
"OSError while reading data") when a browser closes its WebSocket during a
send. Browsers do this on reload or navigation, so the server logs become
noisy. Keep the same close behaviour, but log expected disconnect errors at
debug level and without a traceback.
"""

from pathlib import Path

WEBSOCKET_PY = Path("/opt/openwebrx/owrx/websocket.py")

REPLACEMENTS = [
    (
        '''                except OSError:
                    logger.exception("OSError while writing data")
                    self.close(socketError=True)
                except ValueError:
                    logger.exception("ValueError while writing data")
                    self.close(socketError=True)
''',
        '''                except OSError as exc:
                    if isinstance(exc, (BrokenPipeError, ConnectionResetError, ConnectionAbortedError)):
                        logger.debug("websocket client disconnected while writing: %s", exc)
                    else:
                        logger.exception("OSError while writing data")
                    self.close(socketError=True)
                except ValueError as exc:
                    logger.debug("websocket write after close: %s", exc)
                    self.close(socketError=True)
''',
    ),
    (
        '''                    except IncompleteRead:
                        logger.warning("incomplete read on websocket; closing connection")
                        self.socketError = True
                        self.open = False
                    except OSError:
                        logger.exception("OSError while reading data; closing connection")
                        self.socketError = True
                        self.open = False
''',
        '''                    except IncompleteRead:
                        logger.debug("incomplete read on websocket; closing connection")
                        self.socketError = True
                        self.open = False
                    except OSError as exc:
                        if isinstance(exc, (BrokenPipeError, ConnectionResetError, ConnectionAbortedError)):
                            logger.debug("websocket client disconnected while reading: %s", exc)
                        else:
                            logger.exception("OSError while reading data; closing connection")
                        self.socketError = True
                        self.open = False
''',
    ),
]


def main():
    source = WEBSOCKET_PY.read_text()
    for old, new in REPLACEMENTS:
        if old not in source:
            raise SystemExit("websocket.py patch target not found")
        source = source.replace(old, new, 1)
    WEBSOCKET_PY.write_text(source)
    print("patched owrx/websocket.py")


if __name__ == "__main__":
    main()
