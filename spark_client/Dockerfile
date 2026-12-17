FROM python:3.12-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends openssh-server git ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --create-home --shell /bin/bash spark \
 && mkdir -p /run/sshd
RUN pip install --no-cache-dir "pandas>=2.2,<4" "boto3>=1.34,<2" "psycopg2-binary>=2.9,<3"
# Uygulama kodu imaja KOYULMAZ; DAG her çalışmada main'den çeker.
CMD ["sh", "-c", "echo \"spark:$SSH_PASSWORD\" | chpasswd && exec /usr/sbin/sshd -D -e"]
