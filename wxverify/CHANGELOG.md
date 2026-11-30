# Changelog

## 0.16.28

Meteoblue's three daytime calls are now set in UTC, at 07:10, 10:10
and 19:10 UTC (they were set in site time), so each call keeps the
same moment all year and its site time moves an hour at each clock
change. 07:10 and 19:10 UTC are about seven hours after the 00 and 12
UTC runs, by which time the ICON run had been published on the days
checked; 10:10 UTC is the earliest time at which every served model's
00 UTC run was available on the days checked. The scoring round stays
on site time, at 00:10 by default, and there are still four meteoblue
calls a UTC day. A call time that falls before 05:30 site time is
skipped that day, so the round stays the day's first call. The longest
gap between the set times, from 19:10 to 07:10 UTC, is 12 hours, the
same as the staleness limit: where the scoring round does not fall
inside that gap, the package can read as stale briefly, until the
07:10 call ends.
Upgrading from 0.16.27: install between 00:40 and 06:30 site time.
Installed at other times, that UTC day can need a fifth meteoblue
call, which the credit limit refuses; meteoblue then misses the next
00:10 scoring round once, and one evening call can move to the next
UTC midnight.

## 0.16.27

Meteoblue's daytime calls move to 06:30, 17:10 and 19:10 site time
(they were 07:10, 22:10 and 23:10). The scoring round at the default
00:10 is unchanged. Still four calls a day. This is a short test of
how soon after each run the earliest models are published. The
longest gap between calls is now 10 hours 40 minutes, from 06:30 to
17:10, so the package no longer reads as stale between calls.
Upgrading from 0.16.26: install between 00:40 and 07:10 or between
17:10 and 23:10 site time. Installed between 07:10 and 17:10 or
between 23:10 and midnight, the add-on makes up the latest call time
already passed that day, which is a fifth meteoblue call in that UTC
day, and the daily call budget then refuses the next 00:10 scoring
round once.

## 0.16.26

Meteoblue's daytime calls move to 07:10, 22:10 and 23:10 site time
(they were 07:10, 10:10 and 11:10). The scoring round at the default
00:10 is unchanged. Still four calls a day. This is a short test that
compares what the package serves at 22:10, at 23:10 and at the round.
With no midday call, the gap from 07:10 to 22:10 is 15 hours, so the
package reads as stale (the `feed_stale` monitor reason and the
Forecast page's Stale badge) from about 19:10 until the 22:10 call
each day.
Upgrading from 0.16.25: install between 00:40 and 10:10 site time. An
install later in the day adds calls to a day that has already made
its morning calls, and the next round can then be refused by the
daily call budget.

## 0.16.25

A short trial: meteoblue's three daytime calls all move to the morning.
The set site times are now 00:10, 07:10, 10:10 and 11:10, with no
evening call. The `meteoblue run:` lines show which models have their
00:00Z run by each of the three calls. With 13 hours from 11:10 to the
next round at the default 00:10, meteoblue reads as stale (the
`feed_stale` monitor reason and the Forecast page's Stale badge) for
about the last hour before the round each night, and clears at the
round. Scoring is unchanged.
Install between 00:40 and 08:40 or between 10:10 and 20:40 site time.
Installed between 08:40 and 10:10 or between 20:40 and midnight, that
UTC day needs a fifth meteoblue call, which the credit limit refuses,
and meteoblue misses the next midnight scoring round once. The release
that brings an evening call back must be installed between 00:40 and
07:10 site time.

## 0.16.24

meteoblue's morning and evening calls move 30 minutes later. The set
site times are now 00:10, 08:40, 12:10 and 20:40. At 08:10 and 20:10
two of the six models in the trial did not yet have their new run;
the `meteoblue run:` lines show whether they do by 08:40 and 20:40.
Install between 00:15 and 08:10 or between 12:15 and 20:10 site time.
Installed between 08:10 and 12:10 or between 20:10 and midnight, that
UTC day needs a fifth meteoblue call, which the credit limit refuses,
and meteoblue misses the next midnight scoring round once.

## 0.16.23

meteoblue's morning and evening calls move one hour earlier. The set
site times are now 00:10, 08:10, 12:10 and 20:10. This continues the
trial of 0.16.21: the `meteoblue run:` lines show whether the models'
new runs are ready by then. Install between 00:15 and 09:10 or between
12:15 and 21:10 site time. Installed between 09:10 and 12:10 or between
21:10 and midnight, that UTC day needs a fifth meteoblue call, which
the credit limit refuses, and meteoblue misses the next midnight
scoring round once.

## 0.16.22

Open-Meteo's older forecasts are filled in from Open-Meteo's archive of
past model runs, for the days before a site's first day record, from a
week before its first rain reading. For each model and day, the fill
rebuilds the download the add-on would have made at that day's scoring
round, from the run Open-Meteo served then or an older one. Where the
archive lacks a run, an older run is used or the day stays empty. Rain
is filled, and temperature and wind wherever a day is still empty.
Nothing already stored is changed.

The fill runs by itself after the update, as a background job that lets
every other job go first. It pauses from 22:30 until the night's scoring
round and close are over (02:10 at the default round time). It needs
about 3 hours and about 2,400 Open-Meteo calls, never more than 3,000 in
a day and always at least 300 below the Open-Meteo call limit, so the
add-on's own downloads keep their budget.

What the add-on serves is unchanged. The dashboard's win rate and
history chart and the Overlay page now show Open-Meteo rain for those
older days, and temperature and wind where they were missing. Each
filled day is listed in a new table, `om_archive_cells`. The
`om-archive fill` and `om-archive check` commands run the fill and a
comparison with the add-on's own downloads from the command line.

## 0.16.21

meteoblue is now called at set site times: 00:10, 09:10, 12:10 and 21:10.
`meteoblue run:` lines gain a `local=` field at the end, the call's site
time. Install between 00:15 and 06:10 or between 12:15 and 18:10 site
time. Installed at other times, that UTC day needs a fifth meteoblue
call, which the credit limit refuses, and meteoblue misses the next
midnight scoring round once.

Code comments and test messages state their rules directly. No
behaviour change.

## 0.16.20

Meteosource is now asked for its times in UTC, so its values are filed at
the right hours. A Meteosource reply that does not say it is in UTC is
refused before anything is saved: the Ops page shows "meteosource reply is
not in UTC; nothing was saved" as the feed's error, and the add-on tries
again only at the feed's next scheduled time.

The first start deletes, once, every Meteosource value stored before
this release, with Meteosource's own scores, rankings and download
records. One `meteosource utc fix:` log line gives the counts. Meteosource
stays switched off; switching it back on is a separate choice.

Each meteoblue reply now writes one `meteoblue run:` log line per model:
when the reply came, the model's run time, meteoblue's own update time
when the reply has one, the run stored before, and whether the run is
new.

## 0.16.19

Two open tabs no longer break each other's buttons with "Session
expired". After an add-on restart, a page that was already open needs
one reload.

The daily close is always on: the code for running with it off is
gone, along with the `close-day` command and the Backfill panel on
Ops. Nothing changes for a running install, which already has the
close on.

At start, the add-on logs its version and the SQLite and Python
versions it runs.

Images are now published only after every check in the repository has
passed, and the workflow has no manual run.

## 0.16.18

A wind station that keeps one unchanged reading for hours while the
site's other stations report wind is now flagged in Monitoring, with
one `wind_station_constant:<station>` warning per station. Three new
options set the check, at trial values: `wind_constant_hours` (6),
`wind_constant_other_stations` (3) and `wind_constant_median_ms` (1).
The warning changes nothing in the blend.

A station whose current-conditions poll gets an empty reply or a 404
is now rechecked after 1, 2, 4, 8 and 16 hours, then every 24 hours,
instead of being parked for a day. The Sites page shows the recheck in
the station's status cell, with a Retry now button.

A failed download now shows the provider's own message after the
error, as `; provider says "…"`, with keys, station ids and addresses
masked.

The database's journal mode is now checked on every open. A slower
rollback mode writes an ERROR line and the add-on keeps running; an
unsafe mode stops it.

The hourly forecast API no longer fails when a feed has wind for hours
the chart does not show; those hours are left out.

Cloud cover, gust and wind direction values outside their range are no
longer stored.

The first start upgrades the database to version 18, in seconds:
stations parked for a day are rechecked at once, the unused score
table and the old wind history from before 0.16.14 are removed, and
the stored out-of-range cloud cover, gust and direction values are
removed. The `wind-history prune` command is gone; the upgrade does
its work. Going back to 0.16.17 needs an export taken before the
upgrade.

## 0.16.17

Every page has a new look, and the Forecast page is rebuilt: a day
timeline on top, then hour-by-hour grids for temperature, wind and rain
with one row per model, ordered by ranking; a feed picker; and warnings
per day. The Forecast grids now widen with the browser's text-only
zoom.

Cloud cover, wind gust and wind direction are now downloaded with no
extra provider calls (meteoblue and Meteosource give cloud and
direction, no gust). They are shown only and never scored.

The Ops sample counts now include these rows.

The invalid-sample index is rebuilt once at first start, with its time
written to the log.

The daily forecast record is removed: its job, its gap scan and its two
alerts, and its table is dropped at first start.

A poll for an unknown site now answers "Site not found." instead of an
empty reply.

## 0.16.16

The database keeps far less. Each closed day now stores one scored
forecast per feed, hour and day ahead, the multi-model mean is stored as
its values, and persistence (the yardstick that forecasts an hour with
an earlier hour's own value) is worked out when a page needs it instead
of being stored. The dashboard's win rate and the history chart answer
faster than before.

The Verification page is gone, with the run code and the tables behind
it; scoring, the daily close and the Forecast page do not use them.
Database import is removed too; export stays.

The add-on now stops cleanly. When asked to stop, it has up to 64
seconds to finish or roll back its current work, and Home Assistant
waits up to 79 seconds before forcing it (before, it got about 3
seconds). A stop during the database upgrade rolls the upgrade back, and
the next start runs it again.

The first start of this version upgrades the database (schema 17) and
then compacts it once. The compaction needs about 1 GB of free disk; if
there is not enough, it is skipped with a warning and tried again at the
next start. On a database of several GB the first start takes about two
minutes on a fast computer and longer on a Raspberry Pi; the add-on does
not answer until it finishes. Later starts are quick.

## 0.16.15

The Forecast page's Rain row now shows one model's rain: the model with
the best rain record for that day ahead. Each closed day now records
whether it rained nearby and each model's forecast daily total, and the
daily publication ranks the models for each day ahead over the last 60
closed days: a missed rainy day costs 2 points and a false alarm 1.
Once two models have 20 counted days, only models with 20 or more take
part, and the shown model changes only when another one beats it by 3
points or more; until then the tile shows `ranking updating`. The row
shows the winner's total and wet hours, a rain symbol at 0.2 mm or more
(a rain cloud, or an umbrella when the wettest hour is above 1 mm), and
`Agreement N%` when two or more models are ranked. `No rain forecast`
replaces the dash and the `partial coverage` note. The rain ranking
needs the daily close.

A rain gauge that reads exactly zero while the other stations report
rain, on 3 days in 2 wet spells within 30 days, stops counting for rain
from the next day, and the Sites page shows `rain not counted since
<date>`. It counts again after 3 days in 2 wet spells on which it agrees
with the others. Its temperature and wind still count.

Forecasts now keep two values per hour and day ahead: the first
download after local midnight, which the close scores, and the newest,
which the Forecast page shows. A later download that corrects a value
now replaces it instead of being dropped; the values in between are
not kept.

The first start of this version upgrades the database (schema 16). It
keeps the scored values of the days not yet closed, fills the rain
records of the 60 days before them from the stored history, and removes
the forecast values that are no longer used. On a database of a few GB
this takes about a minute on a fast computer and several minutes on a
Raspberry Pi; the add-on does not answer until it finishes.

## 0.16.14

Each day is now closed and scored once, after it ends (the daily
close). Just after local midnight the close checks the day for gaps in
the station readings, fills them, and scores the day against the
forecasts made for it. If that fails, it is retried once, 1 hour later;
a day not closed by then is marked missed and is never scored. A stored
score is final: it is never redone, even when a reading changes later.
Rankings, winners and wind weights are built from the stored day scores
and published once a day, after the close. The nightly verification
run, which re-scored every past day each night, is gone.

For each feed, the first forecast it downloads on a local day is the
one scored, for that day and the 7 days after it; normally that is the
download just after local midnight. Later downloads refresh the
Forecast page only.

Station readings are now stored as they arrive, and wxverify builds
each hour's values from them. The 5-minute readings are downloaded
through the day, every `obs_interval_minutes` (default 180) until
23:00 and then at fixed slots from 23:00 to 23:59, and every
current-conditions poll is kept. Temperature is the hour's average,
rain the rise in the running total, and wind the highest mean of two
neighbouring readings, which may now be up to 20 minutes apart (was
10). After a day ends, only hours with no reading from any source are
filled from weather.com's hourly download. A closed or missed day is
never downloaded again.

At the first start of this version the switch to the daily close runs
by itself. It builds each site's first publication from the stored
history, then turns the close on, normally within minutes. Every day
before the switch keeps the scores it had, as the starting history: it
stays in the rankings until it ages out of the window, and it is never
scored again. The install day is never closed: closing starts with the
next local day, and the install day's hours after the install are not
scored.

After each publication, the worksheets (the hour-by-hour working) of
verification runs older than the published one are deleted, a little
at a time. The database file keeps its size, and the freed space is
reused.

The time-zone correction is removed, with its Ops panel and the
`timezone correct` and `timezone status` commands. A site's zone is now
changed only with `timezone change`, from the next full local day; the
changeover day is flagged and not scored. Days already closed keep the
zone they were scored under.

On the Ops page the Catch up and Backfill buttons are retired, and
their panel now shows each site's recent days: state, retry time,
failure and publication (Close Status). The routes behind the two
buttons answer 410, so the Home Assistant integration's Backfill and
Catch up buttons get an error until a later integration release
removes them. The Nightly Verification Run Hold now holds nothing:
arming it changes only its panel and banner. The Verification page
keeps the last nightly run as it stood, marked as having stale inputs.

The Overlay page draws today's readings as a provisional line, and
shows one lead time at a time, picked on the page (1 day ahead by
default).

The health monitor now checks that each day closed and published on
time. New warnings: `close_day_missed`, `close_day_thin`,
`close_stage_failed`, `publication_late`, `station_nothing_usable`,
`provider_down`, `daytime_download_missed` (no 5-minute readings stored
for two download intervals) and `station_silent_today` (a station's
poll finds it offline). Once the close is on, `obs_stale`,
`fetch_obs_live`, `pair_score_live`, `obs_station_history_failing` and
`wind_history` are no longer reported.

The new command `wind-history prune` deletes, once, the 5-minute wind
readings stored before this version that the daily close no longer
needs. The install never runs it. Run it with `--dry-run` first; a run
that deletes needs `--restored-backup`, naming a backup from before
this version whose restore you have checked.

A database exported before this version is imported as it stands,
without rebuilding its pairs and scores, and the daily close turns on
for it from the next full local day. The option `obs_jitter_minutes`
is no longer used.

The first start moves the database to schema version 15, which 0.16.13
cannot open. Make a backup before upgrading: the only way back is to
restore that backup with 0.16.13, which loses everything recorded
since.

## 0.16.13

When weather.com refuses access (HTTP 401 or 403), only the kind of
download that was refused now waits: the current-conditions poll, the
hourly readings and the 5-minute readings each wait 1 hour on their
own, for every station, and then try again by themselves. A refused
current-conditions poll no longer stops a station's polls for 24 hours,
and no station is paused or marked failed for it. The hourly readings
download no longer retries six times an hour while access is refused.
The 5-minute readings no longer wait for "Try again" on the Ops page
after a refusal; "Try again" stays for the past-day wind download,
which this key cannot make. Catch-up and backfill are unchanged: a
refusal stops them, as before. Rate limits (429) and server errors
(5xx) are handled as before.

The new health-monitor condition `weathercom_access_refused` (warning)
names the refused downloads, since when they have been refused and
until when they wait. The Key Status panel on Ops shows the same.
Stored error messages now say "access refused (HTTP 401)" or "access
refused (HTTP 403)", without a reason.

At the first start of this version, stations whose current-conditions
polls an earlier refusal stopped for 24 hours are polled again at once.

The database schema is unchanged, so going back to 0.16.12 is a
reinstall of that version. With Home Assistant integration 0.1.8,
released separately, stations show "unknown", not offline, while
access is refused.

## 0.16.12

Open-Meteo and meteoblue give each hour's rain at the end of that
hour. Their rain is now stored at the start of the hour it fell in,
for forecasts fetched after the update; their temperature and wind
are unchanged. Their rain stored before the update is kept, but it is
no longer scored or served, so the rain ranks of the Open-Meteo and
meteoblue models start again from the first forecasts fetched after
the update. At the first start of this version the stored rain scores
are cleared, and the first scoring pass rebuilds them, including the
multi-model mean's rain. A database upgraded by this version cannot be
opened by 0.16.11.

## 0.16.11

The old wind method and its switch are removed: wind is always served
by the weighted method. The Wind History panel on Ops shows the lane's
counts, calls, holds and errors. The health monitor's `wind_history`
warning no longer checks the switch, and the switch's leftover stored
state is removed. The Dashboard notice for a weather.com key that cannot
download wind history for past days now names it as a known limit of
the key, instead of saying the key was refused. The `wind_history`
warning no longer goes off only because of that limit; it still goes
off when the key is refused for today's wind, or when a station's last
collection before midnight was missed.

A switched-off feed, whether off for every site or for one site, is now
left out of the served forecast, the hourly view, the Dashboard wind
weights and the daily forecast record, as it already was left out of
the Leaderboard. A day that only switched-off feeds cover now shows no
forecast. At the first start of this version, six meteoblue models
(NMM22, NEMSGLOBAL, NEMSGLOBAL_E, NEMS12, NEMS12_E and NEMS4) are
switched off once, with their history kept; a model switched back on
afterwards stays on across restarts. The first scoring pass after the
update rewrites the stored meteoblue mean once. A verification run that
was already queued when the update installs fails once because its
feed list changed; the next nightly run starts on its own.

The Sites page now shows, for each station whose latest stored reading
is more than an hour old, how old that reading is.

On the Sites page, a site's feed buttons now lock and show a status
while a change applies. Asking for the state a feed is already in no
longer reruns the rebuild, and the page says nothing changed. The
subscription API response and the `providers enable` and
`providers disable` command output gain a `changed` field. Deleting a
site and removing a station from a site now ask for confirmation first.

The database schema moves to `user_version 9`. Once a database has been
opened by this version, it can no longer be opened by 0.16.10 or
earlier. Back up the add-on before upgrading; going back means restoring
that backup.

## 0.16.10

The Sites card and the verification page now show a site's rain
threshold as stored instead of rounded to one decimal, and the Sites
form's threshold input accepts any decimal, not only tenths. A site's
latitude, longitude, elevation or rain threshold is now rejected with a
422 if it is non-finite (infinity or not-a-number). Before, an infinity
was stored and then broke later reads, and a not-a-number value failed
with a 500. A request body holding a bare NaN or Infinity value that
fails validation now gets back a 422 whose body is valid JSON, instead
of a 500.

A failed database commit is now rolled back before the error is
raised, so a write that fails to commit no longer leaves every later
write failing until the add-on restarts. The pipeline health check no
longer reports a nightly verification chunk as a stuck job while it is
still making progress. Each time the database is opened, at startup or
after an import, a site whose published time zone pointer names a
generation that no longer exists, left over from a deleted site whose
id was reused, gets a new one, provided it has no published generation
of its own. Any other site whose pointer does not name its own
published generation is logged as a warning and left unchanged.

A forecast fetch now queues scoring only when one of its newly stored
samples can be paired with a stored observation, instead of after
every fetch that stored new samples; the check runs in the same write
as the samples, so a failure rolls both back. To keep rankings fresh
when nothing new pairs, the scheduler now queues a score run for each
enabled site whose last completed one is six hours old. An observation
cycle now queues scoring as soon as a station's stored readings change,
so a station that fails later in the same cycle no longer drops it.
Changing the rolling window now requests a rescore for each enabled
site, only when the value actually changes; a site whose score run is
already running finishes it with the old window and picks up the new
one on its next trigger.

## 0.16.9

Each station's wind readings for today are now fetched one last time
shortly before local midnight, about 35 minutes before, with one retry
about 20 minutes before if the first attempt fails. Before, the hours
right before midnight could be lost once the day rolled over.

A finish step now completes days from the past 30 days that were still
waiting for their final wind collection while full history downloads
were held, marking each one either collected or unavailable so it
stops waiting.

The pipeline health check now reports when a station's last wind
collection before midnight was missed for a past day.

Each station's daily call budget now accounts for the extra calls this
final collection and retry need.

## 0.16.8

Long verification work no longer holds up the daily forecast record
and feed fetches in the morning.

A verification run now works through its days in steps, and a step
stops starting new days when another day would likely take it past 5
minutes. Before, one step could run for 20 minutes or more while
everything else waited. Each day still runs whole, so a day that alone
takes longer than 5 minutes still gets a step of its own. The step's
log line now also gives its running time and why it stopped:
`elapsed_s=` and `stop=`, which is `cap` (the step's 7-day limit),
`budget` (the 5 minutes) or `phase_end`.

A verification or time zone correction step that has waited 5 minutes
now takes its turn with other waiting work, oldest first. Before, it
always went after every other waiting job, so a busy queue could keep
it waiting longer than the health check allows. A step put back in the
queue at a restart or after a database import waits its 5 minutes
again, counted from that moment. The daily forecast record and gap
scan still go first.

A feed whose fetch interval is 691 to 720 minutes is now fetched at
690 minutes, 30 minutes before the 12-hour limit after which it reads
as stale. Before, the 12-hour `gem_global` feed fell due exactly at
that limit, so any wait in the queue made it read as stale. Every other
interval is unchanged.

## 0.16.7

The Forecast page now judges each feed's stale badge by the last fetch
that returned a usable forward sample (lead of at least 1 hour), rather
than the newest sample's issue time, and a fetch that stores no new
samples because everything it returned was already on file still counts
and refreshes the badge. The page header shows this same stamp as "Last
fetched", falling back to "fetch time unknown" when a contributing feed
has none yet; meteoblue members are judged by their package feed's
stamp. The hover text on these tiles was reworded twice after the first
pass read as covering the whole page, including the day-detail chart,
when it only covers the feeds behind the forecast tiles. The forecast
page, its auto-poll and the hourly view now all read from one database
snapshot, so a write landing mid-request can no longer pair an old tile
value with a new refresh token and stall the page's own refreshing.
The forecast page, its auto-poll and the hourly view keep reusing the
stored wind feed weights, as in 0.16.6, now inside that one snapshot.
A request whose snapshot opens while the database is being changed
works the weights out fresh and does not store them, so a page never
pairs wind weights with data from a different moment.
Separately, the database import validator now refuses a file whose
schema catalogue has a malformed entry, or whose app tables hold text
that is not valid UTF-8, with a 422 naming the table and column, before
anything is staged or swapped.

Deleting a site now also removes the rest of its saved state (its time
zone record, verification progress, gap-scan failures and snapshot-time
setting), so a new site that gets the same internal number starts fresh
instead of inheriting it. The health check no longer reports gap-scan
failures for a site that no longer exists, including ones left behind by
earlier versions, and a new time zone correction no longer picks up
progress left behind by a deleted site. If a site is deleted while one
of its background jobs is running, that job's result is no longer
recorded against a different job. The add-on log now reports that job's
outcome as `dropped`. Before, it reported the job as completed, deferred
or cancelled even though its outcome was not recorded, or, if the job
had failed, said it would be retried. A forecast record or gap scan
started for a deleted site can no longer write into a new site that gets
the same internal number. A site that was deleted and added again on an
earlier version is not repaired automatically; delete it and add it
again to reset it.

If adding a station failed because weather.com or the elevation lookup
rejected the request, sent back something unreadable or did not answer,
the add-on log could record a full error report holding the weather.com
API key and the station ID, or the station's coordinates. That report is
no longer written. Instead, the add-on logs a one-line warning that
names the provider and the kind of failure, without the key, the station
ID or the coordinates. The add-station request now answers with a short
reason, such as that weather.com rejected the API key or does not know
the station; the add-on's web page still shows only "Request rejected".
When the provider answers that it has had too many requests or has a
server error, nothing changes: the add-on pauses its requests to it and
still answers that its allowance is used up, as before. At the debug log
level the add-on still logs the requests it sends to weather.com and the
elevation lookup, which show the station ID or the coordinates; the API
key stays hidden.

This release adds schema v8: a new `site_feed_state.last_usable_fetch_at`
column, seeded from each feed's last run that stored a valid forward
sample. The migration is one-way: 0.16.6 cannot open a database upgraded
by 0.16.7, because its migration runner refuses to start against a
database whose stored schema version is newer than its own target
version and raises an error instead. Rollback is therefore not a plain
reinstall of 0.16.6 — restore the add-on backup taken before the update.

A new site's history download no longer stops when Open-Meteo refuses
one forecast feed's request (an HTTP 4xx error other than 408 or 429).
That feed's error is recorded and shown as a feed error, and the
download carries on with the site's other feeds; the refused feed gets
no history for that period. If Open-Meteo refuses every feed, the
download stops and retries as before. Rate limits, server errors and
network errors are handled as before.

Adds the DWD ICON-EU regional model for Europe as an eighth Open-Meteo
forecast feed. It switches on by itself for every site the first time
the add-on starts after the update, and it is fetched every 6 hours, out
to 5 days ahead. The model publishes every 3 hours, so this is
six-hourly polling that samples roughly alternate ICON-EU updates. This
adds 4 Open-Meteo calls per site per day (26 to 30 for the example
deployment in the README). ICON-EU covers Europe only. It is on by
default because the add-on's defaults are set for Europe. If a site is
outside Europe, switch ICON-EU off for that site on the Sites page,
under Feed Subscriptions. Left on, that feed shows errors and uses
Open-Meteo calls on every fetch; the site's other feeds are not
affected.

## 0.16.6

Each station's hourly wind is now the highest mean of two consecutive
readings taken at most 10 minutes apart; the daily figure is the highest
of those hourly values. This replaces the old hourly average. The change
takes effect through a background rebuild that refetches the stored wind
history, with weather.com call counts shown, and switches over once it
finishes. Installing 0.16.6 starts the rebuild only: the served wind,
pairs, scores and verification stay on the old figure until the switch
completes. During the switch, wind is unavailable, with progress notes.
Once the switch completes, the wind forecast is weighted by each feed's
recent accuracy on the daily high; the weights are cached and reloaded
as new data arrives.

A new health-monitor condition, `wind_history`, covers the rebuild and
the live wind path, and a "Try again" control appears after a refused
key. weather.com calls are held to a provisional 1,500 a day; the ops
page shows both the configured and the effective limit. A dropped
connection to weather.com during the rebuild is retried after 15
minutes, and that call does not count against the daily allowance.
Deleting a site also removes its wind-rebuild state.

METHODOLOGY_VERSION is now 3. There is no schema version bump.

Rollback before the switch completes is a plain reinstall of 0.16.5
(see below for what is held until then). After the switch, reinstalling
0.16.5 on the same database is unsupported; rollback is a restore of a
backup taken before the upgrade, together with 0.16.5.

## 0.16.5

The nightly scoring job no longer holds the database write lock while it
computes. The pairing phases and the mean-forecast phase each split into
a read-only compute and a short, chunked write that applies the result;
the scoring windows now save per batch instead of one long transaction
per window. Before, one scoring write held the lock for tens of
seconds at a time, and current-condition observation writes queued
behind it. There is no SQL, index or schema change, and no migration.
Rollback consists of reinstalling 0.16.4.

## 0.16.4

The nightly verification run no longer holds the database write lock
while it computes. Each simulated day and each baseline day is now
computed with reads outside the write transaction and then saved in one
short write; before, a multi-day chunk ran inside one write transaction
for the whole computation, and current-condition observation writes
waited behind it. The daily forecast-of-record job gets the same
treatment: compute outside the lock, then one short save. There is no
SQL, index or schema change, and no migration; a verification run in
progress on 0.16.3 resumes on 0.16.4. Rollback consists of reinstalling
0.16.3.

## 0.16.3

Current-condition polls now run in their own scheduling lane. This
release adds two health-monitor warnings for stale or missing main-worker
liveness evidence and delayed current-condition polling, serializes
weather.com requests, and bounds provider-call duration. There is no
database schema change; rollback consists of reinstalling 0.16.2.

### Added

- New health-monitor condition `obs_collection_delayed` (pipeline group,
  severity warning). It trips when a station's current-condition poll is
  15 minutes or more overdue; a due time that cannot be parsed counts as
  overdue. Stations in retry backoff are left out until their own next
  attempt is itself 15 minutes overdue, and the detail shows how many are
  in backoff: `N stations overdue at least 15 min; oldest due
  <time|unknown>; M in backoff`. The condition reads ok during the
  startup grace window.
- New health-monitor condition `main_worker_liveness` (pipeline group,
  severity warning). It uses the main worker's last loop stamp, falling
  back to the later available worker-start or import-state-change time
  when the stamp is missing, unparseable or older than that time. It
  trips when this evidence is at least 15 minutes old and no main-lane
  job claimed at or after it is still running, or when no usable evidence
  exists. Its detail describes stale or missing evidence, not a confirmed
  worker hang.
- New log lines. A `current-obs claim …` line is written for each
  claimed current-condition job, at INFO when lateness or queue wait
  is at least 60 s and DEBUG otherwise. A `slow db write … lock_wait=…
  hold=…` line is written at INFO when either the write-lock wait or
  lock-hold time is at least 1000 ms; both durations are reported in
  milliseconds.
- `/api/observations/current` rows now carry a boolean
  `provider_reported_offline`, true exactly when the station's health
  state is `offline`.

### Changed

- Current-condition polls now run in their own scheduling lane, so
  history and scoring jobs no longer block their scheduling. Polls still
  share the weather.com request slot and database write lock.
- An enabled station whose site is disabled is no longer queued over and
  over. A station whose site no longer exists is now logged as a warning
  (`scheduler: station=… references a missing site; skipping station
  this tick`) instead of being skipped with no message.
- At most one weather.com request is in flight at a time. Adding a
  station waits at most 30 s to acquire the shared weather.com request
  slot; if the wait runs out, the add-on answers HTTP 503 `Weather
  provider busy; station was not added. Try again shortly.`. In that
  case it makes no provider request, uses no budget and adds nothing, so
  repeating the request is safe.
- Every weather.com request now has an overall deadline of its read
  timeout plus 5 s. The read timeouts are 10 s for validate and hourly
  history, 20 s for a history range, and the `request_timeout_seconds`
  setting (default 30) for current conditions. When the deadline passes,
  the error reads `weather.com call exceeded its N s deadline`.
- Forecast tiles: the rain row now reads "3.1 mm · 5 h" (wet hours
  without "~" or "wet").

## 0.16.2

Refuses a database import when an app table name in the uploaded file is
not really an ordinary table.

### Changed

- Database Import now checks, by exact name, that each app table in the
  uploaded file is a genuine ordinary table, using SQLite's own PRAGMA
  `table_list`, which a same-named object inside the uploaded file cannot
  shadow. A file where that name is a view, index, virtual table, or FTS
  shadow table is refused before staging and the swap, so the live
  database is left untouched. The import route also now refuses to run on
  a SQLite runtime older than 3.37.0, where this check is unavailable,
  instead of silently skipping it.

## 0.16.1

Refuses a database import whose forecast times are not in the add-on's
own UTC form.

### Changed

- Database Import now checks every forecast time in the uploaded file and
  refuses the file if any is not in the add-on's own UTC form (for example
  `2026-01-01T00:00:00Z`). The message names the column, and the live
  database is left untouched. Before, such a file was accepted and could
  make the rebuild after the import fail, or count one forecast hour twice.

## 0.16.0

Sizes the budget reservation for Open-Meteo previous-runs requests by what
they ask for, keeps an observation cycle running past one station's empty
response, raises most Open-Meteo forecast horizons, and moves `gem_global`
to a twelve-hour polling interval and estimated run-label cadence.

### Added

- A new optional setting, off unless switched on (`parse_cap_probe`), writes
  one log line per model on each Visual Crossing, Meteoblue or Meteosource
  fetch, saying how many forecast hours the response held, how many the
  add-on keeps and how far ahead they reach. It changes nothing that is
  requested, stored or shown, and it is temporary.
- `GET /api/health/feeds` accepts `?include_sample_count=false` for a
  lighter check: each row then carries a boolean `has_samples` in place of
  the exact `sample_count`. The default response is unchanged.

### Changed

- Open-Meteo previous-runs requests, which backfill and catch-up both
  use, now reserve budget from how many values they ask for and how many
  calendar days they span, following Open-Meteo's documented metering
  rule and rounded up to whole calls, instead of a flat one call.
- Open-Meteo requests for `ecmwf_ifs`, `gfs_global`, `gem_global` and
  `jma_gsm` are extended from 168 to 217 hours, and `icon_global` to 180
  hours, its longest-run maximum; `ukmo_global_deterministic_10km` and
  `meteofrance_arpege_world` stay at 168 hours. Estimated API-call usage is
  unchanged, but more data is stored and processed. A longer request does
  not guarantee a complete last day on the page, because a model may
  return fewer usable hours than requested, and `icon_global`'s 180 hours
  do not always reach the end of that day.
- `gem_global`'s default polling interval and estimated run-label cadence
  change from six to twelve hours, because six-hour labels could imply
  `gem_global` runs outside its twelve-hour schedule. Polling is not
  aligned to provider publication and does not guarantee capturing every
  run. At the default polling intervals, estimated scheduled Open-Meteo
  usage moves from 28 to 26 calls per day, per site with all seven
  models enabled. The issue time assigned to each forward Open-Meteo
  forecast is still estimated from the time of the fetch, not read from
  the provider, and this release does not correct which model run a
  stored forecast is attributed to.
- The Forecast page now shows a daily high and low only when a feed
  covers the whole local day, and says so plainly instead of printing a
  partial-coverage figure when none does.
- Each tile's rain line now states how many hours of the day are expected
  to be wet instead of a percentage. The millimetre total and the
  wet-hour count are both shown only when a feed covers the whole local
  day. When the tile shows a total, the hourly chart's rain bars now come
  from the same feeds and add up to it before it is rounded for display;
  when it does not, the chart has no rain bars.

### Fixed

- A single station's empty response no longer stops the rest of a site's
  observation cycle. A station returning from a history failure now
  keeps the older observations already present in the same seven-day
  response it downloads, so the hours missed while it was unreachable
  are stored without any additional requests, as far back as the
  provider still holds them, up to seven days. A station that stops
  reporting while the provider keeps answering for it is now retried on
  the same growing delay and flagged by the health monitor
  (`/api/health/monitor`), instead of being treated as healthy, while
  any older hours it returns are still stored.

The database schema moves to `user_version 7`. Once a database has been
opened by this version, it can no longer be opened by 0.15.0 or earlier.
Back up the add-on before upgrading; going back means restoring that
backup.

## 0.15.0

Makes the results and health pages report the state they actually read
from, and lets a database written by a version before 0.9.0 open again.

### Added

- Each verification run now records a manifest of the inputs it was
  scored against. The "inputs changed" notice on the verification page
  is derived from that manifest and names which input moved. Runs
  recorded before this release have no manifest and keep the previous
  fingerprint comparison.
- The worker status now reports whether the export sweeper and the
  read-cache warmer have died unexpectedly. Either one could previously
  stop without a trace while the health page stayed green; the health
  verdict now always includes a "process" group that turns red when
  that happens.

### Changed

- The "problem jobs" health condition counts failed work by scope
  rather than by row. For the single-step job types, a failure is
  cleared once a later run of the same job completes successfully; a
  cancelled or unavailable run does not count as recovery. Multi-step
  jobs are still counted by age alone. The detail now names both
  counts ("<n> unresolved failed scopes, <m> stuck/overdue jobs").
  Completions recorded before this release carry no success marker, so
  a failure from before the upgrade clears on the next successful run
  rather than immediately.
- Forecast tiles now show "rebuilding" while the leaderboard cache is
  being rebuilt, instead of a generic low-confidence badge.
- The database connections are closed cleanly when the add-on stops.

### Fixed

- A database last written by a version before 0.9.0 could not be
  opened by 0.11.0 or later ("no such column: tz_generation_id").
  Tables are now created before the migrations run and indexes after
  them, so those older databases upgrade again.
- The leaderboard and composite score, and the published-run freshness
  report shared by the API and the verification page, each read their
  inputs inside one consistent database snapshot. Before, a write
  landing between two of those reads could produce a verdict about a
  state that never existed.
- A pooled database connection handed back mid-transaction is rolled
  back before reuse, with a warning logged, instead of carrying the
  open transaction into the next reader.
- A job that fails for good is never recorded with an empty error any
  more. A weather.com response that is not valid JSON is classified as
  an upstream payload failure with a safe diagnostic, and a site whose
  catch-up pass is aborted is logged as a warning while the other sites
  continue.
- Error details no longer repeat the exception class
  ("RuntimeError: RuntimeError").

The database schema version is unchanged (6). The one addition is a new
table that older versions leave alone, so a database opened by this
version can still be opened by 0.14.0.

## 0.14.0

Stops the nightly run from scoring a day whose measurements are still
arriving, and corrects a misleading reason shown when a forecast
comparison has no usable baseline.

### Changed

- The nightly run no longer scores a day as soon as it can. It now waits
  until either every measurement it needs for that day has arrived and
  nothing new has turned up for an hour, or until 24 hours after the day
  ended — whichever comes first. A day that is not ready is skipped and
  offered again on the next run, so a day is scored once, from settled
  data, rather than from a partial picture.
- Each scored day now records which of those two reasons admitted it.
  Days scored before this release carry no such record, which is exactly
  how a pre-gate day is identified; nothing is filled in retroactively.

### Fixed

- A run can no longer publish results computed from ground truth that
  changed after the run started. Before publishing, every day the run
  marked as changed is re-derived and compared against the values the run
  recorded, and any mismatch stops publication.
- When a forecast comparison had no usable leads in its core window, the
  page blamed the reference forecast — "required baseline missing or
  under-supported" — even when the reference was fine and the forecast
  being checked was the one that dropped every lead. The reason shown now
  names the actual cause.

Includes a database schema update (adds a new column). Once a database
has been opened by this version, it can no longer be opened by 0.13.5 or
earlier.

## 0.13.5

Fixes the verification page's freshness warning, which used to read
"inputs changed" forever once a run had been published.

### Fixed

- The freshness warning now compares current configuration, feed roster
  and daily-truth state against the basis pinned when the run was
  created, instead of against values that advance continuously. It
  recovers to normal once inputs match that basis again. Freshness
  covers configuration, the feed roster and daily truth only, not
  forecasts.
- Runs published before this release have no recorded basis and report
  freshness as unknown until a new run publishes.
- A warning still showing "changed" only means inputs are known to have
  moved since the run's basis; it does not certify inputs fresh.

Includes a database schema update (adds a new column). Once a database
has been opened by this version, it can no longer be opened by 0.13.4
or earlier.

## 0.13.4

Makes container shutdown clean and complete every time, including the
host's scheduled nightly backup, which stops and restarts this add-on.

### Fixed

- If a background task failed to start while others were still starting
  up, the tasks that had already started could be left running instead
  of being shut down with the rest. Shutdown now always accounts for
  every background task it started, however far startup got.
- Shutdown now cancels and waits for all background tasks together and
  logs the outcome of each one by name, instead of stopping partway
  through if an earlier task's cleanup ran into trouble.

## 0.13.3

Speeds up the verification page and API, moves the nightly run later so it
scores complete days, and corrects the import size limit's stated units.

### Changed

- The verification page and the verdicts endpoint share two derivations
  that were being recomputed on every request. They are now cached per
  published run and warmed at startup, so a restart does not leave the
  first visitor paying the full cost.
- The nightly verification run moves from 02:00 to 05:00 local. Over 20
  measured days, every day's observations were final before 05:00, but
  only 11 of 20 were final before 02:00, so the earlier trigger was
  scoring incomplete days.
- The import size limit now states the real limit: the cap is measured
  after decompression, and the panel and refusal messages now say so and
  say what was actually measured. The cap itself is unchanged.
- The nightly hold panel is renamed to say what it actually does — it
  holds the run, not just publishing.

### Fixed

- A comparison-window cell now states its date range and day count.
- A lookup that could raise on a malformed record now returns the
  documented null instead.
- A typographic apostrophe was normalised.

## 0.13.2

Tightens the verification page's coverage disclosure and methodology
labeling so what a run is described by always matches the rules it was
actually scored under.

### Changed

- The conservative coverage sentence — the one that says part of a
  variable was never measured — now always shows when that is true.
  Previously two outcomes were exempted from it, so a page could omit
  the disclosure even when coverage genuinely was incomplete.
- Each run is now described using the methodology version it was scored
  under, not the version the running build ships. A page showing an
  older run no longer borrows the current build's rules to describe it.
- The methodology API now refuses to answer for any version other than
  its own: `contract` and `constants` come back null, with a reason that
  names both the requested version and the build's own version. This is
  the release's one non-additive response-shape change.
- The headline evidence table gained a Decision sample column, showing
  the pairwise count the verdict was based on. It only appears for a run
  scored under a methodology version this build can interpret.
- The provenance label "Contract version" is now "API contract version",
  to make clear it describes the build's payload shape, not the run's
  methodology.

### Notes

- The branch that handles a run scored under a methodology version
  newer than the build ships is exercised only by tests today — no such
  version exists yet, so it has no production exposure until the next
  methodology bump.
- `tie_break.best_by_pooled` can now be null when the ordering basis
  itself was refused.
- There is no rollback for a published run. Undo means reinstalling
  0.13.1 and letting the next nightly run republish under the previous
  rule; the import-based restore path does not work at the live
  database size, and a database export is not a rollback artifact.

## 0.13.1

Fixes a deadlock where verification could never start on a site that had
no ground-truth days yet.

### Fixed

- A site with no `daily_truth` rows had no route to create the first one
  outside the timezone-correction chain, so the settled-through point
  stayed empty and every nightly run recorded "skipped" with "no settled
  truth under the published generation" — permanently, with no way to
  recover.
- Verification now runs a `discover` phase, ordered ahead of `regen`,
  which materializes missing truth days in chunks of 20, resuming across
  chunks via a durable cursor. Discovery looks for gaps anywhere in the
  observed range, not just ahead of existing rows, so observations
  imported later for older dates also become verifiable.
- A day whose truth cannot be built no longer blocks the rest of the run:
  the failure is contained to that day, logged, and discovery continues.

## 0.13.0

Adds an Ops-panel control to start a retrospective timezone correction for a
site, closing the gap for operators who have no route to a container shell.

### Added

- Ops → Timezone Correction: a panel that starts a retrospective timezone
  correction for a site directly from the browser. The panel states, per
  site, whether the action currently applies, when it does not and why,
  whether the last correction failed before it published, and whether a
  published correction's background cleanup stopped before finishing. The
  action is refused (with the domain's own message, not a generic error)
  when it does not apply, and a double-click cannot start two corrections
  for the same site.

### Fixed

- The Timezone Correction panel could report a finished cleanup as stalled:
  the check read the cleanup's two internal records separately, so it could
  catch one before the worker's last commit and the other after, and
  mistake that gap for a stall. The check now reads both records together,
  so it always sees a state the worker actually committed.

## 0.12.0

Raises the Google feed's forecast horizon from 24 hours to the add-on's
full 7-day (168-hour) horizon. The 24-hour value was a local mis-seed, not
a limit of the Google API.

### Changed

- The Google feed's configured maximum forecast lead is now 168 hours
  (7 days), matching every other feed. Existing installations are
  corrected automatically and idempotently on startup; no manual action is
  needed. The database schema is unchanged.
- The Google adapter now paginates to cover the full horizon instead of
  fetching a single 24-hour window. **This raises the Google feed's
  API cost from 1 call per fetch to 7.** If you run Google against a
  metered key, account for the higher call volume before upgrading.
- The roster and composite dashboards now disclose each feed's forecast
  horizon alongside its lead counts, so a feed's coverage is visible
  without cross-referencing configuration.

## 0.11.3

Adds an operator-facing kill switch for the nightly verification chain and
closes a gap where an imported database could carry an active verification
run past the hold.

### Added

- Ops → Nightly Verification Publishing: a control that arms or releases the
  verification publish hold. Arming is never refused, including while a
  chain is running. Releasing is refused with `409` while any site has a
  queued or running verification chain, and the state is left unchanged.
  Upgrading an existing pre-0.11.3 installation arms the hold once during
  startup, so newly scheduled verification runs are blocked until you
  review and release it; a fresh install is not held.

### Changed

- Importing a database now discards the donor's in-flight verification run
  instead of carrying it across the import. Any `verification_run` job
  still `pending` or `running` is failed with
  `suppressed: imported active verification chain`, any run left in a
  non-`published` state is failed with the same reason, and the partial
  evidence of every unpublished run is deleted. Published runs and every
  other job type are untouched.

## 0.11.2

A fix release remediating an external implementation audit of 0.11.1. No
schema change, no migration, and no wire-contract change; the methodology
version is unchanged because the fix makes the code conform to the
methodology it already declared, rather than changing it.

### Fixed

- The condition-4 baseline gate compared each required baseline against its
  own independently derived set of adequate-lead days instead of against
  the candidate's own headline days, contradicting the methodology the code
  documented. This could recommend a blend-depth change for a candidate
  that, restricted to its own headline leads, actually loses to plain
  persistence. The candidate's headline core is now threaded through and
  used for every baseline comparison in the gate.
- The published-fingerprint and attempt-cap checks are now re-evaluated
  immediately before a run starts, not only earlier in the decide phase, so
  a state change between decide and start can no longer slip past them.
- The per-lead observed-wet MAE disclosure grid was computed but never
  rendered on the Verification page; it now displays.

## 0.11.1

A remediation release for the Verification page introduced in 0.11.0. It
corrects how the backtest scores the add-on's own forecast, closes gaps in
the daily forecast-of-record log, and publishes evidence 0.11.0 described
but never produced. Nothing about how the add-on selects or displays a
forecast changes.

### Added

- A `verification_publish_hold` setting that stops the nightly
  verification chain from starting new runs. Set it with
  `wxverify settings set verification_publish_hold 1`; the hold is in
  effect only for the exact value `1`, so an absent or any other value
  leaves the chain running and a fresh install is never silently
  non-verifying. A run already under way is left to finish. Clear the hold
  by setting the same key to `0`.
- The Verification page and `GET /api/verification/status` now report what
  the nightly trigger actually did for the current cycle — started a run,
  skipped it and why, or recorded no decision at all — along with any
  starts that were superseded that night and whether the publish hold is
  on. Until now, "no published verification run for this site yet" was the
  only signal an operator got, whatever the cause.
- The per-feed diagnostics table gains a **Vs recommended** column. A feed
  below the availability floor is now compared against the blend the run
  recommends, over the days the two share, instead of being listed with no
  comparison at all; where no comparison is possible, the table gives the
  reason.
- The system health monitor gains a `record_gap_scan_degraded` condition,
  counting sites whose daily record gap scan could not assess one or more
  dates.

### Fixed

- Under Home Assistant ingress, `GET /api/verification/latest` redirected
  to a path outside the add-on's own mount, so the redirect failed. It is
  now built through the ingress prefix like every other absolute URL in
  the app. Standalone installs were unaffected.
- The all-feed average the backtest compares against was built from every
  feed on the site's pinned roster, including feeds that supplied nothing
  for the day and variable being scored. It is now built from the feeds
  actually resolved for that comparison, in a second pass after the roster
  is settled, so it is a real average of the available feeds rather than a
  diluted one.
- The backtest scored a blend of every feed that had samples, while the
  Forecast page displays a blend of only the feeds that clear its
  selection. Both now use the same set, so the score describes the
  forecast the add-on actually publishes, and the covered hours and
  contributor count reported beside each score describe that same set. The
  daily quantities kept in the forecast-of-record carried the same
  mismatch and are corrected the same way.
- A blend depth could be recommended without having been checked against
  every comparison baseline it is required to beat. The check now works
  from a fixed required list: a baseline that is absent, or that has too
  little history at a given forecast lead, fails the check and is named as
  insufficient rather than quietly skipped. For precipitation, the
  amount check and the did-it-rain check now both always run, instead of
  only whichever one happened to show an improvement.
- A forecast lead could count toward the "enough leads agree" requirement
  at leads where a required baseline had no usable history. Those leads
  are now dropped before the count, and each dropped lead records which of
  three reasons applied — too few days, too few wet or dry days, or a
  missing baseline — so a thin lead and a baseline-less lead are no longer
  reported as the same thing.
- A day's forecast-of-record counted as finished as soon as a single row
  existed for it, so a day interrupted part-way through was sealed
  incomplete and never revisited. A day is now finished only when every
  variable and every lead is present, and an incomplete day is retried
  about once an hour while its late-write window is open. A cell for which
  nothing was knowable at recording time now writes no row at all, instead
  of an empty one that would seal the day.
- The gap scan that closes missing record days only looked forward from
  the newest day already recorded, so a hole left earlier in the log was
  never revisited. It now walks the log itself, back as far as 30 days,
  and visits every day that is not provably complete.
- When the gap scan closes a day whose late-write window has passed, each
  missing entry now records why it is missing: the write was lost, or
  there was nothing to record in the first place. Every entry previously
  got the same reason, which asserted a lost write even where no forecast
  had ever been available.
- A date the gap scan could not assess used to abandon the rest of the
  scan with no trace — the job still reported success and nothing anywhere
  said a date had been skipped. Such a date is now rolled back on its own,
  the rest of the scan still commits, and the failure is recorded durably
  and counted by the system health monitor.
- A verification run could be pinned to inputs that had already moved on,
  because its fingerprint was taken when the nightly trigger decided to
  run rather than when the run started against a snapshot. The run now
  derives its fingerprint from the snapshot it stores. Where the two
  differ, the night's decision is taken again once — re-running every gate
  — and the superseded attempt is recorded, so the trail shows what
  happened.
- Two steps of the verification chain rebuilt their progress record from
  scratch instead of updating it, losing the run they belonged to. A run
  reaching either step would have cancelled itself silently, and gone on
  doing so every night after.
- 0.11.0 described a precipitation-amount error measured only on days it
  actually rained, and always displayed, but nothing computed it. The
  Verification page and the run diagnostics endpoint now show it, for the
  precipitation blend depth the run was scored under, with the number of
  days behind it and a caution when that sample is thin.
- 0.11.0 obliged the release to say so when ranking feeds day by day beats
  every blend depth in use. Nothing made that comparison. Each variable
  now carries that conclusion on the Verification page and in the verdicts
  endpoint. It is diagnostic only — a ranking basis is not something the
  add-on can act on, so the recommendation is unchanged by it.
- An empty diagnostics section on the Verification page now says why it is
  empty and which condition this run failed to meet, instead of leaving an
  operator to guess whether the section was empty or simply not built yet.
- The provenance kept with each recorded forecast cell listed only the
  feeds that supplied samples. It now lists every feed that could have
  taken part — including those configured but silent, and those that can
  never be loaded — and how each one participated, so a feed that
  contributed nothing is distinguishable from one that was never
  considered.
- Two methodology constants were published for the audit trail but wired
  to nothing. They have been removed, and every remaining published
  constant must now be either used or explicitly declared as unused.

### Notes

- **Before deploying this version**, hold the nightly verification chain:
  set `verification_publish_hold` to exactly `1`, and confirm no
  verification run is in progress. Release the hold only after you have
  confirmed the upgrade is healthy.
- Verification results from this version are not comparable with those
  from 0.11.0. The scored blend and the all-feed average have both
  changed, so scores, baselines and recommendations will move even where
  nothing about the forecasts themselves did. Runs published by 0.11.0 are
  left in place; read them as a separate series.
- A verification run now has three more phases and does more work per
  night, so nightly runs take longer than they did in 0.11.0.

## 0.11.0

### Added

- A **Verification** page, with matching read-only `/api/verification/*`
  endpoints, that backtests the add-on's own forecast product. For each past
  day it reconstructs the forecast the add-on would actually have published,
  using only what was known at that morning's decision time, then scores it
  against every individual feed, against a day-before persistence baseline,
  and against the equal-weight average of all feeds — all on the identical set
  of days, so no comparison is won on an easier sample. Daily high and daily
  low are scored separately, as are daily maximum wind, whether precipitation
  occurred, and how much fell. Where a feed or a lead has too little history
  to support a conclusion, the page says so rather than publishing a number.
  Recommendations are advisory: nothing on this page changes the add-on's
  forecast selection on its own.
- Forecast blend depth can now be set per variable, through three new
  options — `forecast_blend_depth_temperature`, `forecast_blend_depth_wind`
  and `forecast_blend_depth_precip`. Each is optional and falls back to the
  global `forecast_blend_depth` when left unset. The Forecast page shows the
  depth in effect for each variable and whether it came from the per-variable
  setting or the global one. Clearing one of these options removes the
  override and restores the global value.
- Three site-timezone commands — `wxverify timezone status`,
  `wxverify timezone correct` and `wxverify timezone change`. Correcting a
  timezone that was recorded wrongly rebuilds history under the corrected
  zone; changing a timezone because a site genuinely moved preserves the
  earlier history and applies the new zone only from an effective date
  forward. Neither happens as a side effect of an ordinary edit, so a routine
  change can no longer silently rewrite history.
- Verification runs and their results are carried through database export and
  restore.

### Changed

- **Correcting a site's timezone shifts historical leaderboard values.** This
  is expected: local days and forecast leads that had been bucketed under the
  wrong timezone are being reclassified, so the scores and rankings derived
  from them change. The corrected history is built alongside the live data and
  only replaces it once its row counts reconcile; while it runs, the site
  reports as recalculating and forecast selection keeps using the previous
  results.
- The Forecast page's precipitation percentage is now labelled **predicted
  wet-hour share** instead of chance of rain. The number never was a
  probability — it is the share of the day's forecast hours that are wet — and
  the new label says what it actually measures.
- The first start after upgrading rebuilds two database tables, including the
  forecast-pair table, and recreates their indexes. This happens once and is
  slower than a normal start, more noticeably on SD or eMMC card storage.

### Notes

- The Verification page names the diagnostics it does not produce rather than
  omitting them silently. **Wet-hour-share verification is deferred to
  methodology version 2** — version 1 declares neither the bin edges nor the
  rule reconciling the predicted share against the observed one, so no such
  evidence is published. **Split-half results have been withdrawn** from the
  page altogether: at the history depth available they could not have carried
  information.

## 0.10.1

### Fixed

- An observation timestamp near the limits of the supported date range,
  carried in a restored or imported database, could interrupt a station's
  observation poll instead of being skipped as unreadable, leaving that
  station's polling schedule stuck.
- A provider backoff counter carried at an extreme value from a restored
  or imported database could stall or fail the retry-delay calculation
  instead of holding at the one-hour maximum.
- A background job whose attempt counter was carried at an extreme value
  from a restored or imported database could stop the add-on outright when
  that job next failed, and start it stopping again after every restart;
  the counter is now brought back into range and the job simply retries or
  gives up as usual.
- A provider backoff record carrying an unreadable retry time or attempt
  count, again only from a restored or imported database, could block
  every future request to that provider with no way to recover, could fail
  the add-station request outright, could make the backoff diagnostic fail
  for every provider at once, and could be reported on the system health
  page as an active backoff the add-on was not in fact applying; such a
  record is now ignored and replaced on the next provider response, the
  diagnostic lists it with an empty attempt count instead of failing, and
  the system health count no longer includes it.

## 0.10.0

### Changed

- `GET /api/health/providers` (and `providers doctor`) now report a 7-day
  recent window per feed instead of a lifetime total: `sample_count`,
  `variables`, `model_run_count`, `latest_issued_at`, `valid_from` and
  `valid_to` are renamed to `recent_sample_count`, `recent_variables`,
  `recent_model_run_count`, `recent_latest_issued_at`, `recent_valid_from`
  and `recent_valid_to`, and each feed now also carries a
  `metrics_window_start` timestamp and a `metrics_schema` marker (currently
  `2`). `bad_sample_count`, `status`, and every other field, including
  `/api/health/feeds`' own lifetime `sample_count`, are unchanged. Any
  integration reading the six renamed fields must switch to the `recent_`
  names; a consumer that needs a true lifetime per-feed count should read
  `/api/health/feeds` instead. The first boot after upgrading builds a new
  database index and is slower than usual — seconds on fast storage,
  possibly longer on SD or eMMC card storage — and happens only once; an
  INFO log line reports when the build finishes.

### Fixed

- A timestamp near the limits of the supported date range could raise an
  unexpected error instead of being reported as unreadable, which could
  blank the monitor page, interrupt a scheduling pass, or, if it reached
  the scheduler, stop the add-on outright on every start until the stored
  value was corrected by hand.
- A job whose retry counter had reached the maximum storable value could
  not be marked failed and would be retried forever, restarting the
  worker each time.
- The stuck-job monitor now recognizes a wider range of malformed
  scheduling timestamps, so a job that cannot be scheduled is surfaced
  instead of going uncounted.

## 0.9.5

### Fixed

- Feeds that had never successfully run bypassed the fetch-interval
  validation added in 0.9.4, so a corrupt or imported interval could
  still schedule provider calls at an invented rate. The interval is
  now validated before the due decision in both the scheduler and the
  catchup path; a feed whose interval cannot be read is skipped with a
  warning and left for the operator to repair.
- Updating a feed through the API now rejects an interval above the
  30-day maximum the scheduler enforces, instead of accepting it and
  silently never applying it.
- The feed list and forecast freshness endpoints no longer fail when a
  stored interval cannot be read; they report the feed as having no
  usable interval, and forecast freshness marks it stale.
- A stored fetch interval with a fractional part is now rejected instead of
  being truncated to a whole minute, so a corrupt or imported value such as
  `1.9` is no longer silently scheduled as a 1-minute cadence. Whole-number
  intervals are unaffected.

### API

- `fetch_interval_minutes` in the `/api/feeds` response can now be
  `null` for a feed whose stored interval is unreadable, where earlier
  versions returned an error. Existing stored values above the maximum
  are left untouched — there is no migration or clamp.

## 0.9.4

### Fixed

- Timestamps that could not be parsed in the job queue or station poll
  state previously caused the affected work to stall silently forever.
  Such values are now repaired when the database is opened, including
  in imported or hand-swapped databases.
- Feed fetch intervals are now validated through one shared check and
  fail closed on an unusable value, instead of risking a paid provider
  call being scheduled at an invented cadence.
- Charts now carry an accessible name, and their status regions exist
  in the page before their content updates, so screen readers announce
  them correctly.
- The version-coherence test now also checks the lockfile, so the
  package metadata, the module version, and the lockfile can no longer
  drift apart unnoticed.
- The health endpoint now reports the most recent database import
  swap.
- Fixed a version mismatch between the package metadata and the module
  that shipped in 0.9.3.

## 0.9.3

### Fixed

- A restored database that contains a value the app itself would never
  write — for example a corrupted timestamp, station cadence, or site
  reference — could previously crash the background worker on every
  scheduling pass, with no way out short of editing the database
  directly. Such rows are now read defensively and either skipped or
  treated safely by default, with a warning logged instead of a crash.
- Interrupting a database operation — for instance while shutting down
  mid-job — could previously let a second operation start against the
  same connection before the first had actually finished. This most
  visibly showed up as a "shutdown reclaim failed" warning that
  deferred job recovery to the next restart instead of completing it
  immediately. Database operations now always finish before their
  connection or lock is released, closing that race entirely.
- Database reads — page loads, the worker's own background checks, and
  chart data requests — previously queued behind one another one at a
  time. They now run concurrently against a small pool of connections,
  which should reduce wait times when several things are happening at
  once.
- Restoring a database while a worker job or a new-station request was
  still in progress could let that job's write land in the
  newly-restored database against rows that no longer meant the same
  thing, corrupting unrelated data. Such writes are now detected and
  rejected, and the affected job or request is safely abandoned
  instead.
- After restoring a database, the app rebuilds its derived scoring
  tables in the background. Previously, restarting the app while that
  rebuild was still running could leave it permanently half-finished,
  while the restored file's own leftover completion marker made the
  app trust incomplete data. The rebuild's progress is now tracked
  durably and automatically resumes on the next start if it was
  interrupted.
- Downloading a database export previously had to fit entirely in the
  browser tab's memory before any of it reached disk, which could
  crash the tab when exporting a large database on a
  memory-constrained device. In browsers that support it, the download
  now streams directly to the file you choose as it arrives; other
  browsers keep the previous behavior unchanged.
- The dashboard skill-curve chart, the overlay chart, and the
  forecast's hourly chart previously rendered only as a graphic, with
  nothing for a screen reader to read once the page loaded. Each chart
  now also shows a plain-language summary and a data table with the
  same numbers, visible to every visitor.
- A forecast feed whose endpoint kept failing could retry on the
  standard backoff schedule fast enough to burn through a metered
  provider's small daily call budget well before that feed's own poll
  interval would normally allow. Retries for a persistently-failing
  feed are now spaced no closer together than the feed's own poll
  interval, after an initial fast retry that still recovers quickly
  from a one-off blip.

## 0.9.2

### Fixed

- A `jobs` row that could not be read back — a corrupt JSON payload, a
  payload that parsed but was not a JSON object, or a BLOB stored in
  `retry_count`/`max_retries` — was previously raised straight out of the
  claim path with nothing to catch it, stopping the worker process. Such a
  row is now dispositioned to `failed` in the same transaction as the claim,
  so an unreadable row costs one job instead of the worker.
- A job that keeps failing was re-enqueued on every scheduler tick, and a
  failing scoring rescore was re-enqueued on every subsequent read of a
  stale cache. Scheduled fetch jobs (feed, observation, and
  current-observation polling) and post-read rescores now back off for a
  cooldown after a terminal failure — one hour for scheduled fetches,
  fifteen minutes for rescore — before being enqueued again automatically.
  Operator-triggered retries (Ops → retry, backfill, and the CLI) are
  unchanged: those still enqueue immediately, so a manual retry is never
  silently dropped by a stale cooldown.
- Polling a current-observation station reserved a Weather.com API call
  before the request was made but never refunded it on a connection
  failure, even when the request never reached the provider. The
  reservation is now refunded for that case. A malformed body on an
  otherwise successful response could also escape the poller's failure
  handling before the usual retry floor was recorded, allowing an immediate
  re-poll of a station that had just failed; it now follows the same
  delayed-retry path as a transport failure.
- Importing a database whose `variable` column holds a BLOB instead of text
  — a state `PRAGMA integrity_check` does not catch, since SQLite's type
  affinity lets a BLOB survive an insert into a TEXT column — is now
  rejected. Import validation also now runs a foreign-key check and rejects
  an upload that fails it.
- `/api/worker/status` now reports `import_rebuild_done_at`, the timestamp
  of the last post-import rebuild. The value has been recorded since import
  rebuilds were added, but the status endpoint's query listed the reported
  keys by name and never included it.

## 0.9.1

### Fixed

- The provider-health API and the ops dashboard's provider panel returned a
  server error whenever any stored forecast sample had a non-text variable
  name. A restored database can legitimately carry such a row, since the
  import validator checks integrity and table presence but not storage
  classes, and a single one of these values broke the entire request. Those
  values are now rendered in a hex-quoted form instead of failing the whole
  response.

## 0.9.0

### Added

- `/api/worker/status` now reports cumulative per-callback database read timing
  (`read_timing`, `read_timing_since`): lock wait, executor dispatch and query
  execution, with call counts, error counts and maxima. Reads taking 250 ms or
  more in any phase now log a warning.
- `/api/worker/status?counts=exact` reports exact `forecast_samples` and
  `forecast_pairs` row counts. Opt-in, so the default five-minutely poll does
  not pay for them.
- A progress bar appears at the top of the page when a full-page navigation
  takes longer than 150 ms, and respects `prefers-reduced-motion`.

### Changed

- Provider health collects per-feed sample metrics in three index-covered
  statements instead of one query per feed, removing a long read-lock hold that
  delayed other API reads.
- Win-rate scoring now selects the latest forecast per feed and valid time in SQL instead of
  fetching every reissue and reducing in Python, and resolves the active-feed set once per query
  instead of once per row. Locally measured 1.6–2.2x faster depending on forecast lead time, ~2x for
  the common case, on a 444k-row database.
- New indexes are built on first start after this update, which adds a few
  seconds to that one startup and roughly 48 MB of database size at 444k
  forecast pairs.

## 0.8.13

- Fixed: the ops dashboard reported "never run / due" for a feed whose every
  fetch attempt had failed, instead of "error" — the two health API
  endpoints already agreed on "error" for the same state, but the ops
  dashboard tested `last_run_at is None` before checking `last_error`.
  Marking a feed's fetch as failed records the error without ever setting
  `last_run_at`, so a feed that has never once completed successfully kept
  reading as "never run / due" indefinitely instead of surfacing the error.
  All three surfaces now derive status in the same order.

## 0.8.12

- Fixed: the ops dashboard and the health-feeds API endpoint each ran
  a full `COUNT(*)` over the entire forecast-samples history just to
  report whether a feed had recent data. Both now use a bound-seek
  existence probe instead, while the health endpoint continues to
  report the exact same sample count as before. The health endpoint
  is polled every five minutes by the Home Assistant integration, so
  this removes the last unbounded read on that path.

## 0.8.11

- Fixed: six hot read-path queries each bound only a prefix of their
  covering index, leaving a middle column unbound, so SQLite could
  never reach the selective range predicate that follows it in index
  order and fell back to scanning. Each query now enumerates the
  bounded candidate grid and issues one fully-bound index seek per
  candidate. Measured warm, best-of-3, on real data, with every
  rewrite asserted set-equal to the original output first:
  feed-freshness lookup ~980x, scoring-feed lookup ~1172x, composite
  ~16x, leaderboard ~8x, accuracy curve ~7x, forecast build ~4x,
  dashboard ~3x faster; the forecast tiles poll's unchanged-data
  response dropped from 1135ms to 15ms.
- Fixed: a shared site-resolution helper introduced during the above
  work caused full forecast-page builds to load the enabled-site list
  twice. It now returns early for an explicit site id and reuses the
  caller's already-loaded list otherwise; behavior is unchanged.

## 0.8.10

- Fixed: a second DB import started while one was already in progress
  could race the first, corrupting derived state. The import endpoint
  now rejects a concurrent import with `409 Conflict`; the admission
  lock is held through the background rebuild and backup sweep, not
  just until the handler returns, since two overlapping sweeps could
  otherwise delete each other's backups.
- Fixed: two fast sequential imports within the same wall-clock second
  could produce colliding backup filenames. Backup filenames now
  include a random token (`wxverify-<timestamp>-<token>Z.db.bak`); the
  sweep regex still matches the older bare-timestamp filename shape so
  backups written by earlier versions remain sweepable after upgrade.
- Added: a 900s timeout on stalled import uploads, returning `408`.

## 0.8.9

- Fixed: a job claimed by the worker when Home Assistant stops the
  add-on was left stranded in `running` status forever. The worker now
  reclaims its own in-flight job on cancellation, returning it to
  `pending` so the next start picks it back up.
- Fixed: `wxverify-<timestamp>Z.db.bak` backup files accumulated
  indefinitely with nothing ever deleting them. A new sweep now keeps
  exactly the newest valid backup and removes the rest, running at
  startup and after each import; it never prunes when the newest file
  fails a validity check, and never deletes the backup the current
  import just created. Backups are also excluded from Supervisor
  snapshot archives (`backup_exclude`).

## 0.8.8

- Fixed: leaderboard and composite reads could time out during a scoring
  rebuild. Scoring previously held one long write transaction for the
  whole rebuild, blocking reads for the duration; it is now serialized
  into short batched write transactions (24 cells per transaction), so
  reads interleave between batches instead of queuing behind a single
  long lock hold.
- Changed: route-triggered rescores are now fire-and-forget — a stale
  cached read returns immediately and the rescore runs in the
  background, instead of the request waiting on the rescore to enqueue.
- Changed: worker and scoring milestones now log at INFO instead of
  DEBUG, and all logs go to stdout, so rebuild progress is visible in
  the add-on log without raising the log level.
- Added: `scripts/bench_route_during_rebuild.py`, a bench script that
  measures route latency while a scoring rebuild is running.

## 0.8.7

- Fixed: today's forecast now covers the full local calendar day (the
  "forecast of record"). Daily aggregation for the Today tile previously
  started its window at the current hour rather than local midnight, so
  the tile under-reported the daily max and degraded to "partial" as the
  day went on even though earlier hours had already been forecast. The
  window now starts at local midnight, and elapsed hours resolve to the
  freshest forecast run that covers them.

## 0.8.6

- Fixed: leaderboard and skill-curve reads no longer stall behind a slow
  live rescore. Cache-backed leaderboard windows are now served
  stale-while-revalidate, the same as composite scoring: a stale cached
  snapshot is served immediately while a rescore is enqueued in the
  background, instead of recomputing live inside the request. A site or
  variable with no applicable input returns an empty result without
  enqueueing any work.
- Changed: the leaderboard, curve, composite, and dashboard-page rescore
  enqueues now share one cooldown-guarded helper, so a persistently
  failing scoring job cannot be re-enqueued on every poll from any of
  those routes. An enqueue failure never fails a read that already has
  rows to serve.
- No config or API response-shape changes: the leaderboard, curve, and
  composite JSON contracts are unchanged.

## 0.8.5

- Fixed: the database export's first download attempt could still be cut off
  after about 30 seconds through Home Assistant's ingress and Nabu Casa. The
  ingress proxy cancels any single long streaming response, regardless of how
  the download is started — a page fetch was cut off just the same as a
  navigation download — so the 0.8.4 fetch approach did not help. The export
  is now downloaded in sequential 4 MB chunks (roughly 17 requests for a
  64 MB export), so no single response lives long enough to be cut. Each chunk
  is validated and retried on failure, and the reassembled file's size is
  checked against the export before it is saved. If any chunk cannot be
  fetched, a direct browser-native download link is shown against the retained
  export file, preserving the resume-and-retry behaviour from 0.8.3.

## 0.8.4

- Fixed: the database export's first download attempt could still be cut off
  after about 30 seconds when opened through Home Assistant's ingress and Nabu
  Casa — a bare download link routed the transfer onto the browser's legacy
  navigation-download channel, which Cloudflare/ingress cancels at 30 seconds
  on large files. The export is now downloaded on the browser's normal fetch
  channel and saved as a local file, bypassing the legacy channel entirely,
  and the status line shows bytes received as it downloads. If the fetch fails
  for any reason, a direct browser-native download link is shown against the
  retained export file, preserving the resume-and-retry behaviour added in
  0.8.3.

## 0.8.3

- Fixed: a database export interrupted partway through download — for example
  over Home Assistant's ingress — could not be resumed. The browser's
  automatic retry failed with an "unknown export id" error, and the download
  had to be restarted from scratch, which hit the same interruption again. The
  prepared export snapshot was being deleted the moment the response finished,
  even when the download had been aborted, so the retry had nothing left to
  resume from. The prepared export is now retained, letting an interrupted
  download resume where it left off or be re-requested, and a periodic sweeper
  reclaims old export files after about an hour instead of relying on
  delete-on-download.

## 0.8.2

- Fixed: exporting a large database through Home Assistant's ingress failed
  on the first download attempt — the stream dropped partway with a
  "Connection lost" error, and a browser retry was needed to complete it.
  Export snapshots are now gzip-compressed before download, so the transfer
  is far smaller and completes on the first attempt.
- Changed: Ops → Database Import now automatically detects and decompresses
  a gzipped export, while still accepting an uncompressed `.db` file. No
  action is needed — older uncompressed exports keep importing as before.

## 0.8.1

- Fixed: Ops → Database Export failed to start with a 415 error when the
  add-on was opened through Home Assistant's ingress. The same failure
  affected other bodyless actions — catch-up, backfill, and delete — which
  ingress forwards without a declared content type. The request guard now
  checks its content-type allowlist only when a Content-Type is actually
  declared, so these bodyless requests are no longer rejected. Same-origin
  and CSRF protection are unchanged.

## 0.8.0

- Fixed: importing a large database no longer fails at HA ingress's 16 MiB
  request-size cap. The add-on now streams the upload instead of buffering
  the whole request in memory, so an offline-edited database can be
  re-imported up to the add-on's existing 256 MiB import limit.
- Changed: Ops → Database Export now prepares the snapshot and then streams
  it (begin → poll status → download) instead of building and sending it in
  a single blocking request. First-attempt exports of a large database no
  longer time out waiting for the snapshot to finish. The previous
  `GET /api/export/db` endpoint has been removed.

## 0.7.1

- Fixed: far-horizon forecast tiles (6–7 days out) could show an identical
  daily high and low — a single collapsed value — with only one point in the
  hourly view, when the top-ranked feed supplied just one sample at that
  range. Feed selection now prefers feeds with enough hourly coverage (≥12
  hours) to form a real daily high/low, falling back gracefully at the very
  edge of the forecast range.

## 0.7.0

- Changed: wind consensus now uses a 90th-percentile estimator across all
  reporting stations instead of median + outlier filtering. Exposed or gusty
  stations that read genuinely higher wind speeds were previously discarded
  as statistical outliers; they are now counted toward the consensus value.
- Fixed: the Meteoblue feed now explicitly requests km/h, °C, and mm units
  from the provider instead of relying on its (locale-dependent) default,
  preventing a unit mismatch in wind readings.
- Temperature and precipitation consensus are unchanged in this release.

## 0.6.0

- Added: Ops → Database Export downloads a consistent snapshot of the live
  database (`VACUUM INTO`), safe to take while the worker is running.
- Added: Ops → Database Import uploads a previously exported `.db` file and
  fully replaces the live database with it, so an operator can edit values
  offline and re-import instead of waiting on an in-app data migration. The
  upload is validated (integrity check, schema version, required tables)
  before anything is swapped, the current database is automatically backed
  up to `/data/wxverify-<timestamp>Z.db.bak` first, and the swap happens
  in-process (WAL-safe reopen) with no add-on restart. After a successful
  import, consensus observations, forecast pairs, and cached scores are
  rebuilt in the background.
- Both endpoints are operator-only, reached the same way as the rest of the
  add-on UI (HA ingress auth), and the existing same-origin/CSRF mutation
  guard applies to the import upload as it does to every other write.

## 0.5.0

- Added: a new Forecast landing page (replaces the previous dashboard
  redirect at `/`) showing 8 day tiles, Today through +7. Each tile blends
  the top-N best-verifying feeds per weather variable per day, computed from
  existing forecast data with no new fetching.
- Added: `forecast_blend_depth` option (default 2, range 1-6) controlling how
  many top feeds are blended per variable/day.
- Added: hourly HTMX drill-down per day tile, with a per-feed spread toggle.
- Added: a minimum-coverage guard plus stale/partial badges shown when feed
  data for a tile is incomplete.
- Added: the forecast page auto-polls roughly every 5 minutes and leaves any
  open day detail untouched when nothing has changed.
- Changed: navigation now puts Forecast first, ahead of Dashboard/Sites/Ops.

## 0.4.2

- Fixed: dashboard loads no longer stall behind a slow Composite recompute.
  Composite scoring for the rolling/all-time windows is now served from the
  persisted score cache (stale-while-revalidate) instead of being recomputed
  live on every request. The previous live recompute could take up to ~16s
  and, because it ran on the single serialized database reader connection,
  blocked every other dashboard read for that same span. A stale cache entry
  is now served immediately while a rescore is enqueued in the background;
  custom day-window queries are unaffected and continue to compute live.
- No config or API response-shape changes: the `/api/composite` response
  contract (a bare JSON list) is unchanged.

## 0.4.1

- Fixed: the skill chart and dark theme no longer revert to old styles after an
  add-on upgrade. Static assets are now served from a versioned path
  (`/static/0.4.1/…`) so Home Assistant fetches fresh files on each release
  instead of serving the cached copy from the previous version.
- Changed: lead-day labels now show plain words only ("Today", "Tomorrow",
  "+2 days", …). The redundant `D+N` codes alongside each label have been
  removed.
- Changed: the weather-data attribution in the page footer is now a single
  combined line instead of one `<span>` per provider.
- Fixed: horizontal tables now scroll smoothly on iOS (momentum scrolling
  re-enabled via `-webkit-overflow-scrolling: touch`).

## 0.4.0

- Web UI overhaul aimed at non-expert operators. The dashboard now leads with a
  plain-language verdict, and the station leaderboard is ranked with everyday
  explainers instead of raw metrics.
- The skill curve is labelled in words and its curve API was restructured to
  serve the labelled representation.
- HA-native theming: the interface now follows Home Assistant's light/dark theme
  automatically.
- Responsive layouts for phone-width screens, with navigation corrected for the
  Ingress-served path.

## 0.3.2

- Add `backup: cold` — the Supervisor now stops the add-on while taking a
  backup, so the WAL SQLite database is snapshotted consistently (a hot
  backup could capture a mid-commit db/-wal pair that fails at restore).
- Fix: `python -m wxverify --version` now reports the add-on version (was
  frozen at 0.1.0). The package, project, and add-on versions are synced
  and a regression test pins them together.
- Docs: README Monitoring section now documents the actual supervision
  model — the Watchdog toggle gates both crash-restart and Docker-HEALTHCHECK-
  unhealthy restart; turning it off disables all Supervisor restarts
  including crash recovery.

## 0.3.1

- Fix: request decimal precision (`numericPrecision=decimal`) on current-observation
  and hourly/7-day observation fetches from the Weather.com PWS API — previously
  temperature, dew point, and wind values were integer-rounded (history-range fetch
  already had this parameter).
- Add: best-effort Supervisor discovery publish at startup — the add-on posts its
  host and port to the HA Supervisor discovery endpoint so a companion integration
  can locate it without manual configuration. Fail-open: any HTTP error, unexpected
  status, or absent `SUPERVISOR_TOKEN` (standalone/dev) is logged and startup
  continues normally.

## 0.3.0

- New: wxverify now runs its own adaptive per-station current-observation poller
  for Weather.com PWS stations, absorbing the upload-cadence tracking and the
  online / offline / transient / terminal state machine formerly provided by the
  separate **py-weather** add-on. wxverify is now the sole caller for these
  stations; py-weather is deprecated (see its README for migration notes).
- New route: `GET /api/observations/current` — returns the latest stored
  observation per station in native units, together with per-station poll
  diagnostics (state, last-seen timestamp, learned cadence). A companion Home
  Assistant integration can surface these as HA entities using this route.
- New config options: `min_interval_seconds` (floor for the per-station learned
  poll interval, default `300`), `max_backoff_seconds` (terminal holding cadence,
  default `86400`), `request_timeout_seconds` (per-request Weather.com timeout,
  default `30`), and `weathercom_daily_call_limit` (daily Weather.com API call
  cap, default `3000`, sized above natural poll volume for typical fleets; the
  existing budget guard remains the hard backstop).
- Schema upgraded to v3: adds per-station poll-state and latest-observation
  tables; migration runs automatically on start with no operator action required.
- Unchanged: the native hourly-history stream and scoring continue to consume
  Weather.com's native hourly aggregates; current-observation samples are stored
  separately and never feed scoring.

## 0.2.1

- Revised logging levels throughout with a documented four-level policy
  (ERROR/WARNING/INFO/DEBUG). DEBUG now traces all feed fetches, DB, queue,
  scheduler, backfill, and catchup operations, and scoring; per-job INFO cycle
  lines, service start/stop, and scoring-run milestones are emitted at INFO.
  API keys in request URLs are redacted from log output at every level. The
  `## Logging` section in the README documents the policy. No change to weather
  data, scoring, monitoring, or the HTTP API.

## 0.2.0

- New: `GET /api/health/monitor` verdict endpoint — returns a structured JSON
  envelope grouping health conditions into four categories: `pipeline`
  (observation staleness, worker liveness), `budget` (per-provider API call
  reservations), `db` (SQLite readability), and `monitor` (monitor-subsystem
  self-check). The overall status is `ok`, `degraded`, or `unknown`; individual
  condition groups carry `ok`/`degraded`/`unknown` verdicts with structured
  detail payloads.
- New: three operator toggles in add-on options — `monitor_pipeline` (bool,
  default true), `monitor_budget` (bool, default true), `monitor_db` (bool,
  default true) — allow selectively disabling condition groups that are not
  relevant to a given deployment.
- New: HA monitoring package documented in README — a ready-made `rest`
  sensor polling `/api/health/monitor` plus a `degraded` binary sensor, and
  two automations (notify on degraded, auto-clear on recovery) — so operators
  can surface add-on health inside Home Assistant without custom scripting.

## 0.1.2

- Fixed: static assets (CSS/JS) returning 404 under Home Assistant Ingress —
  `IngressPathMiddleware` now restores the ASGI `root_path`/`path` invariant so
  `StaticFiles` resolves correctly behind the Supervisor ingress proxy; the
  dashboard was unstyled in 0.1.1.

## 0.1.1

- Fixed: Web UI now loads correctly through Home Assistant Ingress — the URL
  prefix is taken from the Supervisor proxy's `X-Ingress-Path` header on every
  request instead of a boot-time value that could be empty; a stale CSRF cookie
  left by 0.1.0 is cleaned up automatically on upgrade.
- Fixed: the add-on is no longer restarted by the Supervisor watchdog during
  long scoring passes — the container healthcheck tolerates busy periods,
  scoring runs in smaller per-phase transactions, and the persistence baseline
  is rebuilt incrementally (~30× faster) with a new database index speeding up
  score aggregation.
- Fixed: worker failures now appear in the add-on log (warnings on retried
  jobs, errors on permanent failures, notices for deferrals and provider
  backoffs), with API keys — including OpenWeatherMap's `appid` — redacted from
  all messages.
- Fixed: connection-level fetch failures (DNS failure, connection refused,
  connect timeout) no longer consume API call budgets — the reservation is
  refunded when the request provably never reached the provider.

## 0.1.0

First public release as a Home Assistant add-on.

- De-nested from standalone private repo into the public add-on repository.
- Ingress-only FastAPI app with in-process async worker (single process, D9).
- SQLite state at `/data/wxverify.db`; options from `/data/options.json`.
- Forecast providers: Meteoblue, Weather.com, VisualCrossing, OpenWeatherMap,
  WeatherAPI, Meteosource, Google — all optional, activated by API key.
- JSON API: `/api/sites`, `/api/composite`, `/api/leaderboard`,
  `/api/worker/status`, `/api/health/*`.
- New endpoint: `GET /api/health/backoffs` — active domain-backoff diagnostics.
- Supervisor watchdog on `GET /api/sites` for automatic restart on failure.
- CI: `wxverify-gates` lint job (ruff + pyright strict + pytest).
- Supply-chain: SHA-pinned `find-addons` and `changed-files` CI actions.
