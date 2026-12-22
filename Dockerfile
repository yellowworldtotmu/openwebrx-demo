FROM jketterl/openwebrx:stable@sha256:58686d24893664f7a72570ad8e1bf106f980dac4fccfe84af2b6e2486557e2ba

COPY sim-sdr/rtl_tcp_sim.py /opt/demo/rtl_tcp_sim.py
COPY openwebrx/settings.sim.json /opt/demo/settings.sim.json
COPY openwebrx/bookmarks.json /opt/demo/bookmarks.json
COPY render/run.sh /opt/demo/run.sh
COPY render/patch_websocket.py /tmp/patch_websocket.py
COPY mic/mic_service.py /opt/demo/mic/mic_service.py
COPY mic/index.html /opt/demo/mic/index.html

RUN chmod +x /opt/demo/run.sh \
    && python3 /tmp/patch_websocket.py \
    && rm /tmp/patch_websocket.py

ENV S6_CMD_ARG0=/opt/demo/run.sh
EXPOSE 8080
