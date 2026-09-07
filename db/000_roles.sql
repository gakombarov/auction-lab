DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'auction_user') THEN
        CREATE USER auction_user;
END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'observer') THEN
        CREATE USER observer;
END IF;
END $$;

ALTER ROLE auction_user WITH PASSWORD :'auction_pw';
ALTER ROLE observer WITH PASSWORD :'obs_pw';

GRANT CONNECT ON DATABASE auction TO auction_user;
GRANT CONNECT ON DATABASE auction TO observer;

GRANT pg_monitor TO observer;