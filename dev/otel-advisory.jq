def only: type == "array" and length == 1;

"go.opentelemetry.io/otel/exporters/otlp/otlptrace" as $module |
"GHSA-fjhj-hvgg-j937" as $id |
now < ("2027-01-13T00:00:00Z" | fromdateiso8601) and
only and (.[0].results | only and (.[0] |
  .source == {type: "lockfile", path: $manifest} and
  (.packages | only and (.[0] |
    .package.ecosystem == "Go" and .package.name == $module and .package.version == "1.48.0" and
    [.groups[].ids] == [[$id]] and
    (.vulnerabilities | only and (.[0] |
      .id == $id and
      [.affected[] | select(.package.ecosystem == "Go" and .package.name == $module)
        | {ranges, versions, upper: .database_specific.last_known_affected_version_range}] == [{
          ranges: [{type: "SEMVER", events: [{introduced: "1.0.0-RC1"}]}],
          versions: null,
          upper: "< 1.3.0"
        }]
    ))
  ))
))
