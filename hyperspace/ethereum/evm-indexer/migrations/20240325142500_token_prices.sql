create table token_prices
(
    denom     TEXT             not null
        constraint token_prices_pk
            primary key,
    price_usd double precision not null,
    precision INT              not null
);
