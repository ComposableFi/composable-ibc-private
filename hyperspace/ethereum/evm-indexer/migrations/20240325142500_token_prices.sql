create table token_prices
(
    denom     TEXT             not null,
    price_usd double precision not null,
    precision INT              not null

        constraint token_prices_pk
            primary key
);

