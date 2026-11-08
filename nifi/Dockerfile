FROM apache/nifi:1.28.1
USER root
ADD https://jdbc.postgresql.org/download/postgresql-42.7.5.jar /opt/nifi/drivers/postgresql.jar
RUN chmod 755 /opt/nifi/drivers && chmod 644 /opt/nifi/drivers/postgresql.jar
USER nifi
