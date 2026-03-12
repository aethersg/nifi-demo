FROM postgres:16-alpine

COPY infra/postgres/entrypoint.sh /usr/local/bin/nifi-demo-postgres-entrypoint.sh
RUN chmod +x /usr/local/bin/nifi-demo-postgres-entrypoint.sh

ENTRYPOINT ["nifi-demo-postgres-entrypoint.sh"]
CMD ["postgres"]
