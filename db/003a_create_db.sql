SELECT 'CREATE DATABASE lab'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'lab')\gexec