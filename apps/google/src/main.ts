import { homedir } from 'node:os';
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import postgres from 'postgres';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import {
  PostgresDestination,
  PostgresSyncHistory,
  postgresSession,
  warehouse,
} from '@eltjs/elt-postgresql';
import {
  GOOGLE_HEALTH_SCOPES,
  GOOGLE_SEARCH_CONSOLE_SCOPE,
  googleSession,
} from '@eltjs/google-auth';
import { GoogleHealthSource } from '@eltjs/source-google-health/google-health-source';
import { SearchConsoleSource } from '@eltjs/source-google-search-console/search-console-source';

const clientId = process.env.GOOGLE_OAUTH_CLIENT_ID;
const clientSecret = process.env.GOOGLE_OAUTH_CLIENT_SECRET;
if (
  clientId === undefined ||
  clientId === '' ||
  clientSecret === undefined ||
  clientSecret === ''
)
  throw new Error(
    'Set GOOGLE_OAUTH_CLIENT_ID and GOOGLE_OAUTH_CLIENT_SECRET to a Desktop-type OAuth client whose project has searchconsole.googleapis.com and health.googleapis.com enabled.',
  );

const warehouseUrl = 'postgres://warehouse:warehouse@127.0.0.1:55432/warehouse';

// The app owns its warehouse, and its rows can be loaded again: it applies
// the declaration of elt-postgresql at start, and a stale table is made
// again, empty.
{
  await using sql = postgres(warehouseUrl, { max: 1, onnotice: () => {} });
  await warehouse.apply(postgresSession(sql), { rows: 'replace' });
}
const directory = join(
  process.env.XDG_CONFIG_HOME ?? join(homedir(), '.config'),
  'elt',
);

// Search Console, every stream; readers see each stream as
// marts.search_console_<stream>.
const requester = await googleSession({
  clientId,
  clientSecret,
  scopes: [GOOGLE_SEARCH_CONSOLE_SCOPE],
  directory,
  clock: globalThis,
});
const source = new SearchConsoleSource({
  requester,
  siteUrls: ['sc-domain:ezz.sh'],
});
const destination = new PostgresDestination({ url: warehouseUrl });

// Google Health, every stream reloaded whole each pass; readers see each
// stream as marts.health_<stream>.
const health = new GoogleHealthSource({
  requester: await googleSession({
    clientId,
    clientSecret,
    scopes: GOOGLE_HEALTH_SCOPES,
    directory,
    clock: globalThis,
  }),
});

await new Pipeline({
  clock: globalThis,
  history: new PostgresSyncHistory({ url: warehouseUrl }),
  connections: [
    new Connection({
      name: 'google-search-console',
      source,
      destination,
      steps: [
        new Copy(source.sites, destination.table('search_console_sites'), {
          id: 'search-console:sites',
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
        new Copy(
          source.sitemaps,
          destination.table('search_console_sitemaps'),
          {
            id: 'search-console:sitemaps',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          },
        ),
        new Copy(
          source.sitemapContents,
          destination.table('search_console_sitemap_contents'),
          {
            id: 'search-console:sitemapContents',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          },
        ),
        new Copy(
          source.searchAnalyticsDaily,
          destination.table('search_console_search_analytics_daily'),
          {
            id: 'search-console:searchAnalyticsDaily',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          },
        ),
        new Copy(
          source.searchAnalyticsQueries,
          destination.table('search_console_search_analytics_queries'),
          {
            id: 'search-console:searchAnalyticsQueries',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          },
        ),
        new Copy(
          source.searchAnalyticsPages,
          destination.table('search_console_search_analytics_pages'),
          {
            id: 'search-console:searchAnalyticsPages',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          },
        ),
        new Copy(
          source.searchAnalyticsCountries,
          destination.table('search_console_search_analytics_countries'),
          {
            id: 'search-console:searchAnalyticsCountries',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          },
        ),
        new Copy(
          source.urlInspection,
          destination.table('search_console_url_inspection'),
          {
            id: 'search-console:urlInspection',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          },
        ),
        new Copy(
          source.urlInspectionSitemaps,
          destination.table('search_console_url_inspection_sitemaps'),
          {
            id: 'search-console:urlInspectionSitemaps',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          },
        ),
        new Copy(
          source.urlInspectionReferrers,
          destination.table('search_console_url_inspection_referrers'),
          {
            id: 'search-console:urlInspectionReferrers',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          },
        ),
      ],
    }),
    new Connection({
      name: 'google-health',
      source: health,
      destination,
      steps: [
        new Copy({ name: 'identity' }, destination.table('health_identity'), {
          id: 'health:identity',
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
        new Copy({ name: 'profile' }, destination.table('health_profile'), {
          id: 'health:profile',
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
        new Copy({ name: 'settings' }, destination.table('health_settings'), {
          id: 'health:settings',
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
        new Copy(
          { name: 'irnProfile' },
          destination.table('health_irn_profile'),
          {
            id: 'health:irnProfile',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'pairedDevices' },
          destination.table('health_paired_devices'),
          {
            id: 'health:pairedDevices',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'activeEnergyBurned' },
          destination.table('health_active_energy_burned'),
          {
            id: 'health:activeEnergyBurned',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'activeMinutes' },
          destination.table('health_active_minutes'),
          {
            id: 'health:activeMinutes',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'activeMinutesByActivityLevel' },
          destination.table('health_active_minutes_by_activity_level'),
          {
            id: 'health:activeMinutesByActivityLevel',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'activeZoneMinutes' },
          destination.table('health_active_zone_minutes'),
          {
            id: 'health:activeZoneMinutes',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'activityLevel' },
          destination.table('health_activity_level'),
          {
            id: 'health:activityLevel',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy({ name: 'altitude' }, destination.table('health_altitude'), {
          id: 'health:altitude',
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
        new Copy(
          { name: 'basalEnergyBurned' },
          destination.table('health_basal_energy_burned'),
          {
            id: 'health:basalEnergyBurned',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'bloodGlucose' },
          destination.table('health_blood_glucose'),
          {
            id: 'health:bloodGlucose',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy({ name: 'bodyFat' }, destination.table('health_body_fat'), {
          id: 'health:bodyFat',
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
        new Copy(
          { name: 'coreBodyTemperature' },
          destination.table('health_core_body_temperature'),
          {
            id: 'health:coreBodyTemperature',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'dailyHeartRateVariability' },
          destination.table('health_daily_heart_rate_variability'),
          {
            id: 'health:dailyHeartRateVariability',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'dailyHeartRateZones' },
          destination.table('health_daily_heart_rate_zones'),
          {
            id: 'health:dailyHeartRateZones',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'dailyHeartRateZoneRanges' },
          destination.table('health_daily_heart_rate_zone_ranges'),
          {
            id: 'health:dailyHeartRateZoneRanges',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'dailyOxygenSaturation' },
          destination.table('health_daily_oxygen_saturation'),
          {
            id: 'health:dailyOxygenSaturation',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'dailyRespiratoryRate' },
          destination.table('health_daily_respiratory_rate'),
          {
            id: 'health:dailyRespiratoryRate',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'dailyRestingHeartRate' },
          destination.table('health_daily_resting_heart_rate'),
          {
            id: 'health:dailyRestingHeartRate',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'dailySleepTemperatureDerivations' },
          destination.table('health_daily_sleep_temperature_derivations'),
          {
            id: 'health:dailySleepTemperatureDerivations',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'dailyVo2Max' },
          destination.table('health_daily_vo2_max'),
          {
            id: 'health:dailyVo2Max',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy({ name: 'distance' }, destination.table('health_distance'), {
          id: 'health:distance',
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
        new Copy(
          { name: 'electrocardiogram' },
          destination.table('health_electrocardiogram'),
          {
            id: 'health:electrocardiogram',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy({ name: 'exercise' }, destination.table('health_exercise'), {
          id: 'health:exercise',
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
        new Copy(
          { name: 'exerciseEvents' },
          destination.table('health_exercise_events'),
          {
            id: 'health:exerciseEvents',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'exerciseSplits' },
          destination.table('health_exercise_splits'),
          {
            id: 'health:exerciseSplits',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'exerciseSplitSummaries' },
          destination.table('health_exercise_split_summaries'),
          {
            id: 'health:exerciseSplitSummaries',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'exerciseRoutes' },
          destination.table('health_exercise_routes'),
          {
            id: 'health:exerciseRoutes',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'heartRate' },
          destination.table('health_heart_rate'),
          {
            id: 'health:heartRate',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'heartRateVariability' },
          destination.table('health_heart_rate_variability'),
          {
            id: 'health:heartRateVariability',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy({ name: 'height' }, destination.table('health_height'), {
          id: 'health:height',
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
        new Copy(
          { name: 'hydrationLog' },
          destination.table('health_hydration_log'),
          {
            id: 'health:hydrationLog',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'irregularRhythmNotification' },
          destination.table('health_irregular_rhythm_notification'),
          {
            id: 'health:irregularRhythmNotification',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'irregularRhythmNotificationAlertWindows' },
          destination.table(
            'health_irregular_rhythm_notification_alert_windows',
          ),
          {
            id: 'health:irregularRhythmNotificationAlertWindows',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'irregularRhythmNotificationHeartBeats' },
          destination.table('health_irregular_rhythm_notification_heart_beats'),
          {
            id: 'health:irregularRhythmNotificationHeartBeats',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'nutritionLog' },
          destination.table('health_nutrition_log'),
          {
            id: 'health:nutritionLog',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'nutritionLogNutrients' },
          destination.table('health_nutrition_log_nutrients'),
          {
            id: 'health:nutritionLogNutrients',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'oxygenSaturation' },
          destination.table('health_oxygen_saturation'),
          {
            id: 'health:oxygenSaturation',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'respiratoryRateSleepSummary' },
          destination.table('health_respiratory_rate_sleep_summary'),
          {
            id: 'health:respiratoryRateSleepSummary',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'runVo2Max' },
          destination.table('health_run_vo2_max'),
          {
            id: 'health:runVo2Max',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'sedentaryPeriod' },
          destination.table('health_sedentary_period'),
          {
            id: 'health:sedentaryPeriod',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy({ name: 'sleep' }, destination.table('health_sleep'), {
          id: 'health:sleep',
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
        new Copy(
          { name: 'sleepStages' },
          destination.table('health_sleep_stages'),
          {
            id: 'health:sleepStages',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'sleepShortAwakenings' },
          destination.table('health_sleep_short_awakenings'),
          {
            id: 'health:sleepShortAwakenings',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'sleepOutOfBedSegments' },
          destination.table('health_sleep_out_of_bed_segments'),
          {
            id: 'health:sleepOutOfBedSegments',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'sleepStageSummaries' },
          destination.table('health_sleep_stage_summaries'),
          {
            id: 'health:sleepStageSummaries',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy({ name: 'steps' }, destination.table('health_steps'), {
          id: 'health:steps',
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
        new Copy(
          { name: 'swimLengthsData' },
          destination.table('health_swim_lengths_data'),
          {
            id: 'health:swimLengthsData',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'timeInHeartRateZone' },
          destination.table('health_time_in_heart_rate_zone'),
          {
            id: 'health:timeInHeartRateZone',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy({ name: 'vo2Max' }, destination.table('health_vo2_max'), {
          id: 'health:vo2Max',
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
        new Copy({ name: 'weight' }, destination.table('health_weight'), {
          id: 'health:weight',
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
        new Copy({ name: 'floors' }, destination.table('health_floors'), {
          id: 'health:floors',
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
        new Copy(
          { name: 'totalCalories' },
          destination.table('health_total_calories'),
          {
            id: 'health:totalCalories',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
        new Copy(
          { name: 'caloriesInHeartRateZone' },
          destination.table('health_calories_in_heart_rate_zone'),
          {
            id: 'health:caloriesInHeartRateZone',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          },
        ),
      ],
    }),
  ],
  admission: new SemaphoreSlim(2),
}).run();
