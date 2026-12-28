SELECT EXISTS (
    SELECT FROM app.editors e
    JOIN app.titles requested ON requested.museum=e.museum
    JOIN app.titles original ON original.museum=e.museum
    WHERE e.can_replay AND e.museum=$1 AND editor=$2 AND issuer=$3 AND subject=$4
      AND requested.exhibition=$5 AND requested.locale=$6
      AND original.exhibition=$7 AND original.locale=$8
);
