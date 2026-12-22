FROM jketterl/openwebrx:stable

COPY rtl_tcp_sim.py /opt/sim/rtl_tcp_sim.py

ENTRYPOINT ["python3", "-u", "/opt/sim/rtl_tcp_sim.py"]
CMD ["--host", "127.0.0.1", "--port", "1234", "--rate", "250000", "--center", "198000"]
