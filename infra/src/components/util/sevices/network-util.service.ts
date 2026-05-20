import {BindingScope, ContextTags, inject, injectable} from "@loopback/core";
import {repository} from "@loopback/repository";
import {UtilBindings} from '../keys';
import {ProfileUtil} from './profile-util.service';
import {BaseLogger} from '../../../logging';
import {CloudEventUtil, } from '../../util/sevices/cloudevent-util.service';
import {CacheBindings, InfraModelCache, NetworkTypeCache} from '../../cache'
import {TipBindings, TipRestAPI} from '../../tip';
import {InfrastructureRepository, InfraTypeRepository, OrganizationRepository, VenueNetworkPortMappingRepository, VenueRepository, WiredPortNetworkMappingRepository, WiredPortsRepository} from '../../../repositories';
import {NetworkRepository} from '../../../repositories/network.repository';
import {AttachedNetworkRepository} from '../../../repositories/attached-network.repository';
import {InfraNetworkRepository} from '../../../repositories/infra-network.repository';
import {RADIUS_REGEX} from '../../../models/network';
import {ACCESS_NETWORK_SERVICE_TYPES, AP_UPLINK_NETWORK_CONFIGURATION, blockClientConfig, BUILT_NETWORK_TYPES, enterpriseSecurityMapping, FABRIC_NETWORK_CONFIGURATION, IEEE80211KBANDCONFIG, NUMBER_OF_SSID, passPhraseSecurityMapping, radSecStaticConfiguration, ssidMPSK, ssidMPSKService, ssidOpenObj, ssidPskObj, ssidWPA2, wanMgmtObj, wanObj, wanVlanObj, wanWithoutIpv4Obj, WIRELESS_NETWORK_TYPES_MAPPING, WIRELESS_NETWORK_TYPES_NAME_MAPPING} from '../../../constants';
import {APIClient, APIClientBindings} from '../../api-client';
import {ReaderDbDataSource} from '../../../datasources';
import {ConfigUtil} from './config-util.service';
import { MPSKAPI } from "../../mpsk";
import { MPSKBindings } from "../../mpsk/keys";
import { CGWBindings, CGW_ERROR_MESSAGE, CGW_ERROR_CODE } from '../../cgw';
import { EntityHandler, EntityBindings } from '../../entity';
import { PromisePool } from '@supercharge/promise-pool';
import _ from 'lodash';
import moment from "moment-timezone";
const crypto = require("crypto");

const algorithm = "aes-256-cbc";
const keyValue: any = process.env.AES_KEY || "";
const key: any = Buffer.from(keyValue, "hex");
const ivValue: any = process.env.AES_IV || "";
const iv: any = Buffer.from(ivValue, "hex");

// Valid ISO 639-2/3 language codes for Passpoint friendly-name validation
const VALID_LANG_CODES = new Set([
  // ISO 639-1 (2-letter codes)
  'aa', 'ab', 'af', 'ak', 'am', 'an', 'ar', 'as', 'av', 'ay', 'az',
  'ba', 'be', 'bg', 'bh', 'bi', 'bm', 'bn', 'bo', 'br', 'bs',
  'ca', 'ce', 'ch', 'co', 'cr', 'cs', 'cu', 'cv', 'cy',
  'da', 'de', 'dv', 'dz',
  'ee', 'el', 'en', 'eo', 'es', 'et', 'eu',
  'fa', 'ff', 'fi', 'fj', 'fo', 'fr', 'fy',
  'ga', 'gd', 'gl', 'gn', 'gu', 'gv',
  'ha', 'he', 'hi', 'ho', 'hr', 'ht', 'hu', 'hy', 'hz',
  'ia', 'id', 'ie', 'ig', 'ii', 'ik', 'in', 'io', 'is', 'it', 'iu',
  'ja', 'jv',
  'ka', 'kg', 'ki', 'kj', 'kk', 'kl', 'km', 'kn', 'ko', 'kr', 'ks', 'ku', 'kv', 'kw', 'ky',
  'la', 'lb', 'lg', 'li', 'ln', 'lo', 'lt', 'lu', 'lv',
  'mg', 'mh', 'mi', 'mk', 'ml', 'mn', 'mr', 'ms', 'mt', 'my',
  'na', 'nb', 'nd', 'ne', 'ng', 'nl', 'nn', 'no', 'nr', 'nv', 'ny',
  'oc', 'oj', 'om', 'or', 'os',
  'pa', 'pi', 'pl', 'ps', 'pt',
  'qu',
  'rm', 'rn', 'ro', 'ru', 'rw',
  'sa', 'sc', 'sd', 'se', 'sg', 'si', 'sk', 'sl', 'sm', 'sn', 'so', 'sq', 'sr', 'ss', 'st', 'su', 'sv', 'sw',
  'ta', 'te', 'tg', 'th', 'ti', 'tk', 'tl', 'tn', 'to', 'tr', 'ts', 'tt', 'tw', 'ty',
  'ug', 'uk', 'ur', 'uz',
  've', 'vi', 'vo',
  'wa', 'wo',
  'xh',
  'yi', 'yo',
  'za', 'zh', 'zu',
  // ISO 639-2/3 (3-letter codes)
  'aar', 'abk', 'ace', 'ach', 'ada', 'ady', 'afh', 'afr', 'ain', 'aka',
  'akk', 'ale', 'alt', 'amh', 'ang', 'anp', 'ara', 'arc', 'arg', 'arn',
  'arp', 'arw', 'asm', 'ast', 'ava', 'ave', 'awa', 'aym', 'aze', 'bak',
  'bal', 'bam', 'ban', 'bas', 'bej', 'bel', 'bem', 'ben', 'ber', 'bho',
  'bis', 'bla', 'bod', 'bos', 'bra', 'bre', 'bua', 'bug', 'bul', 'byn',
  'cad', 'car', 'cat', 'ceb', 'ces', 'cha', 'chb', 'che', 'chg', 'chk',
  'chm', 'chn', 'cho', 'chp', 'chr', 'chu', 'chv', 'chy', 'cor', 'cos',
  'cre', 'crh', 'csb', 'cym', 'dak', 'dan', 'dar', 'del', 'den', 'deu',
  'dgr', 'din', 'div', 'doi', 'dsb', 'dua', 'dum', 'dyu', 'dzo', 'efi',
  'egy', 'eka', 'ell', 'elx', 'eng', 'enm', 'epo', 'est', 'eus', 'ewe',
  'ewo', 'fan', 'fao', 'fas', 'fat', 'fij', 'fil', 'fin', 'fon', 'fra',
  'frm', 'fro', 'frr', 'frs', 'fry', 'ful', 'fur', 'gaa', 'gay', 'gba',
  'gez', 'gil', 'gla', 'gle', 'glg', 'glv', 'gmh', 'goh', 'gon', 'gor',
  'got', 'grb', 'grc', 'grn', 'gsw', 'guj', 'gwi', 'hai', 'hat', 'hau',
  'haw', 'heb', 'her', 'hil', 'hin', 'hit', 'hmn', 'hmo', 'hrv', 'hsb',
  'hun', 'hup', 'hye', 'iba', 'ibo', 'ido', 'iii', 'iku', 'ile', 'ilo',
  'ina', 'ind', 'inh', 'ipk', 'isl', 'ita', 'jav', 'jbo', 'jpn', 'jpr',
  'jrb', 'kaa', 'kab', 'kac', 'kal', 'kam', 'kan', 'kar', 'kas', 'kat',
  'kau', 'kaw', 'kaz', 'kbd', 'kha', 'khm', 'kho', 'kik', 'kin', 'kir',
  'kmb', 'kok', 'kom', 'kon', 'kor', 'kos', 'kpe', 'krc', 'krl', 'kru',
  'kua', 'kum', 'kur', 'kut', 'lad', 'lah', 'lam', 'lao', 'lat', 'lav',
  'lez', 'lim', 'lin', 'lit', 'lol', 'loz', 'ltz', 'lua', 'lub', 'lug',
  'lui', 'lun', 'luo', 'lus', 'mad', 'mag', 'mah', 'mai', 'mak', 'mal',
  'man', 'mar', 'mas', 'mdf', 'mdr', 'men', 'mga', 'mic', 'min', 'mkd',
  'mlg', 'mlt', 'mnc', 'mni', 'moh', 'mon', 'mos', 'mri', 'msa', 'mul',
  'mun', 'mus', 'mwl', 'mwr', 'mya', 'myv', 'nah', 'nau', 'nav', 'nbl',
  'nde', 'ndo', 'nds', 'nep', 'new', 'nia', 'niu', 'nld', 'nno', 'nob',
  'nog', 'non', 'nor', 'nqo', 'nso', 'nya', 'nym', 'nyn', 'nyo', 'nzi',
  'oci', 'oji', 'ori', 'orm', 'osa', 'oss', 'ota', 'pag', 'pal', 'pam',
  'pan', 'pap', 'pau', 'peo', 'pli', 'pol', 'pon', 'por', 'pro', 'pus',
  'que', 'raj', 'rap', 'rar', 'roh', 'rom', 'ron', 'run', 'rup', 'rus',
  'sad', 'sag', 'sah', 'sam', 'san', 'sas', 'sat', 'scn', 'sco', 'sel',
  'sga', 'shn', 'sid', 'sin', 'slk', 'slv', 'sma', 'sme', 'smj', 'smn',
  'smo', 'sms', 'sna', 'snd', 'snk', 'sog', 'som', 'sot', 'spa', 'sqi',
  'srd', 'srn', 'srp', 'srr', 'ssw', 'suk', 'sun', 'sus', 'sux', 'swa',
  'swe', 'syc', 'syr', 'tah', 'tam', 'tat', 'tel', 'tem', 'ter', 'tet',
  'tgk', 'tgl', 'tha', 'tig', 'tir', 'tiv', 'tkl', 'tlh', 'tli', 'tmh',
  'tog', 'ton', 'tpi', 'tsi', 'tsn', 'tso', 'tuk', 'tum', 'tur', 'tvl',
  'twi', 'tyv', 'udm', 'uig', 'ukr', 'umb', 'urd', 'uzb', 'vai', 'ven',
  'vie', 'vol', 'vot', 'wak', 'wal', 'war', 'was', 'wln', 'wol', 'xal',
  'xho', 'yao', 'yap', 'yid', 'yor', 'ypk', 'zap', 'zbl', 'zen', 'zgh',
  'zha', 'zho', 'znd', 'zul', 'zun', 'zza',
]);

// Mapping of known snake_case Passpoint keys to their kebab-case equivalents
const PASSPOINT_SNAKE_TO_KEBAB: Readonly<Record<string, string>> = {
  'domain_name': 'domain-name',
  'venue_name': 'venue-name',
  'nai_realm': 'nai-realm',
  'anqp_3gpp_cell_net': 'anqp-3gpp-cell-net',
  'roaming_consortium': 'roaming-consortium',
  'wan_metrics': 'wan-metrics',
  'ipaddr_type_available': 'ipaddr-type-available',
  'friendly_name': 'friendly-name',
  'access_network_type': 'access-network-type',
  'venue_group': 'venue-group',
  'venue_type': 'venue-type',
};

export type MultiPassphraseEntry = {
  password: string;
  vlanId: number;
  expiresOn?: string;
  upRateKbps?: number;
  downRateKbps?: number;
  passphraseId?: number;
};

export type MpskResult = {
  success: boolean;
  failedCount: number;
  successfulEntries: MultiPassphraseEntry[];
  failedEntries: string[];
};

/**
 * Normalize snake_case keys in a Passpoint advanced config object to kebab-case.
 * Returns the original value unchanged if it is not a plain object.
 */
function normalizePasspointKeys(advanced: any): any {
  if (typeof advanced !== 'object' || Array.isArray(advanced) || advanced === null) {
    return advanced;
  }
  const converted: Record<string, any> = {};
  for (const [key, value] of Object.entries(advanced)) {
    const kebabKey = PASSPOINT_SNAKE_TO_KEBAB[key] ?? key;
    const existing = converted[kebabKey];
    if (existing !== undefined) {
      // Duplicate: both snake_case and kebab-case versions of the same key exist.
      // Merge arrays (deduplicate), for scalars keep the later value.
      if (Array.isArray(existing) && Array.isArray(value)) {
        const combined = [...existing, ...value];
        converted[kebabKey] = [...new Set(combined)];
      } else {
        converted[kebabKey] = value;
      }
    } else {
      converted[kebabKey] = value;
    }
  }
  // If wan-metrics is a colon-separated string, parse it into the structured object
  if (typeof converted['wan-metrics'] === 'string') {
    converted['wan-metrics'] = parseWanMetricsString(converted['wan-metrics']);
  }
  return converted;
}

/**
 * Parse a WAN metrics string in hostapd format into a structured object.
 * Format: <WAN Info>:<DL Speed>:<UL Speed>:<DL Load>:<UL Load>:<LMD>
 * WAN Info is a hex byte: B0-B1 = Link Status (1=up,2=down,3=testing), B2 = Symmetric, B3 = At Capacity
 */
function parseWanMetricsString(str: string): Record<string, any> | null {
  if (!str || typeof str !== 'string') return null;
  const parts = str.split(':');
  if (parts.length !== 6) return null;

  const wanInfo = parseInt(parts[0], 16);
  if (isNaN(wanInfo)) return null;

  const linkStatusValue = wanInfo & 0x03; // bits 0-1
  const linkStatusMap: Record<number, string> = {1: 'up', 2: 'down', 3: 'testing'};
  const linkStatus = linkStatusMap[linkStatusValue];
  if (!linkStatus) return null;

  const symmetric = !!(wanInfo & 0x04);    // bit 2
  const atCapacity = !!(wanInfo & 0x08);   // bit 3

  const downlink = parseInt(parts[1], 10);
  const uplink = parseInt(parts[2], 10);
  const downlinkLoad = parseInt(parts[3], 10);
  const uplinkLoad = parseInt(parts[4], 10);
  const lmd = parseInt(parts[5], 10);

  if ([downlink, uplink, downlinkLoad, uplinkLoad, lmd].some(v => isNaN(v))) return null;

  return {
    'link-status': linkStatus,
    symmetric,
    'at-capacity': atCapacity,
    downlink,
    uplink,
    'downlink-load': downlinkLoad,
    'uplink-load': uplinkLoad,
    lmd
  };
}

/**
 * Serialize a structured wan-metrics object back to the hostapd string format.
 * Format: <WAN Info hex>:<DL Speed>:<UL Speed>:<DL Load>:<UL Load>:<LMD>
 * WAN Info byte: B0-B1 = Link Status (1=up,2=down,3=testing), B2 = Symmetric, B3 = At Capacity
 */
function serializeWanMetrics(wm: Record<string, any>): string {
  const linkStatusMap: Record<string, number> = {'up': 1, 'down': 2, 'testing': 3};
  let wanInfo = linkStatusMap[wm['link-status']] || 1;
  if (wm.symmetric) wanInfo |= 0x04;
  if (wm['at-capacity']) wanInfo |= 0x08;
  const wanInfoHex = wanInfo.toString(16).padStart(2, '0');

  const dl = Number(wm.downlink) || 0;
  const ul = Number(wm.uplink) || 0;
  const dlLoad = Number(wm['downlink-load']) || 0;
  const ulLoad = Number(wm['uplink-load']) || 0;
  const lmd = Number(wm.lmd) || 0;

  return `${wanInfoHex}:${dl}:${ul}:${dlLoad}:${ulLoad}:${lmd}`;
}

@injectable({tags: {[ContextTags.KEY]: UtilBindings.NETWORK_UTIL}, scope: BindingScope.SINGLETON})
export class NetworkUtil extends BaseLogger {
  constructor(
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @repository(WiredPortNetworkMappingRepository)
    public wiredPortNetworkMappingRepository: WiredPortNetworkMappingRepository,
    @repository(NetworkRepository)
    public networkRepository: NetworkRepository,
    @repository(AttachedNetworkRepository)
    public attachedNetworkRepository: AttachedNetworkRepository,
    @repository(InfraNetworkRepository)
    public infraNetworkRepository: InfraNetworkRepository,
    @repository(InfraTypeRepository)
    public infraTypeRepository: InfraTypeRepository,
    @repository(OrganizationRepository)
    public organizationRepository: OrganizationRepository,
    @repository(WiredPortsRepository)
    public wiredPortsRepository: WiredPortsRepository,
    @repository(VenueNetworkPortMappingRepository)
    public venueNetworkPortMappingRepository: VenueNetworkPortMappingRepository,
    @inject(TipBindings.REST_API) public tipService: TipRestAPI,
    @inject(UtilBindings.PROFILE_UTIL) private profileUtil: ProfileUtil,
    @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
    @inject(UtilBindings.CLOUD_EVENT_UTIL) private cloudEventUtil: CloudEventUtil,
    @inject(CacheBindings.NETWORK_TYPE_CACHE) private networkTypeCache: NetworkTypeCache,
    @inject(CacheBindings.INFRA_MODEL_CACHE) private infraModelCache: InfraModelCache,
    @inject('datasources.db') private readerDataSource: ReaderDbDataSource,
    @inject(UtilBindings.CONFIG_UTIL) private configUtil: ConfigUtil,
    @inject(MPSKBindings.MPSK_API) private mpskApi: MPSKAPI,
    @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,
    @inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,

  ) {
    super({identifier: "NetworkUtil"});
  }

  generateRoamingOKC(identityId: any, logPrefix: string = '') {
    try {
      this.infoWithPrefix(logPrefix, `generateRoamingOKC: [${identityId}]`)

      let roamingKey = crypto.randomBytes(32).toString("hex");
      let cipher = crypto.createCipheriv(algorithm, key, iv);
      let encrypted = cipher.update(roamingKey);
      encrypted = Buffer.concat([encrypted, cipher.final()]);

      encrypted = encrypted.toString("hex")

      if (encrypted.length < 64) {
        encrypted = encrypted.padEnd(64, "0"); // Pad with zeros if too short
      } else if (encrypted.length > 64) {
        encrypted = encrypted.substring(0, 64); // Truncate if too long
      }

      return encrypted;

    } catch (err) {
      this.errorWithPrefix(logPrefix, `generateRoamingOKC: [${identityId}] Error: `, err)
      throw err;
    }
  }

  updateWirelessConfigurationObject(wirelessConfiguration: any, identityId: any) {
    try {

      this.info(`updateWirelessConfigurationObject: user:${identityId} wirelessConfiguration ${JSON.stringify(wirelessConfiguration)}`)

      if (wirelessConfiguration.hasOwnProperty("ieee80211k")) {
        wirelessConfiguration.ieee80211k["neighbor-reports"]["band-config"] = IEEE80211KBANDCONFIG
      }

      return wirelessConfiguration;

    } catch (err) {
      this.error(
        `getIdsFromMapping: user:${identityId} Error while getting ids from mapping :  ${Util.stringifyError(err)}`
      );
      throw err;
    }
  }

  is6GBandPresent(wirelessInfrastructures: any[], wirelessVenues: any[], logPrefix: string = ""): boolean {
    try {
      this.debugWithPrefix(logPrefix, `is6GBandPresent -- wirelessInfrastructures: ${JSON.stringify(wirelessInfrastructures)}`);

      if (!Array.isArray(wirelessInfrastructures) && !Array.isArray(wirelessVenues)) {
        this.warnWithPrefix(logPrefix, `is6GBandPresent -- wirelessInfrastructures & wirelessVenues is not an array`);
        return false;
      }

      if (wirelessInfrastructures.length === 0 && wirelessVenues.length === 0) {
        this.debugWithPrefix(logPrefix, `is6GBandPresent -- wirelessInfrastructures & wirelessVenues arrays are empty`);
        return false;
      }

      // Check if any infrastructure has 6G in its bands array
      const has6G = wirelessInfrastructures.some((infra: any) =>
        Array.isArray(infra.bands) && infra.bands.includes("6G")
      );

      const hasVenue6G = wirelessVenues.some((venue: any) =>
        Array.isArray(venue.bands) && venue.bands.includes("6G")
      );

      this.debugWithPrefix(logPrefix, `is6GBandPresent -- result Infra: ${has6G} venue: ${hasVenue6G}`);
      return has6G || hasVenue6G;

    } catch (err) {
      this.errorWithPrefix(logPrefix, `is6GBandPresent -- Error checking for 6G band:`, err);
      return false;
    }
  }

  /**
   * Validates wiredVenue array to ensure all venue IDs, infraType IDs, and port numbers exist
   * @param wiredVenue - Array of venue-infraType-port mappings
   * @param orgId - Organization ID for context
   * @param identityId - User identity for logging
   */
  async validateWiredVenue(wiredVenue: any[], orgId: number, identityId: any): Promise<void> {
    try {
      if (!wiredVenue || !Array.isArray(wiredVenue) || wiredVenue.length === 0) {
        this.debug(`validateWiredVenue: user:${identityId} No wiredVenue data to validate`);
        return;
      }

      this.info(`validateWiredVenue: user:${identityId} Validating ${wiredVenue.length} wiredVenue entries`);

      // Collect all unique IDs for batch validation
      const venueIds = [...new Set(wiredVenue.map(item => item.venueId))];
      const allInfraTypeIds = [...new Set(wiredVenue.flatMap(item =>
        item.infraTypes.map((it: any) => it.infraTypeId)
      ))];

      // Validate all venues exist and are active
      const venues = await this.venueRepository.find({
        where: {
          venueId: {inq: venueIds},
          isActive: true,
          orgId: orgId
        }
      });

      const foundVenueIds = venues.map(v => v.venueId);
      const missingVenueIds = venueIds.filter(id => !foundVenueIds.includes(id));

      if (missingVenueIds.length > 0) {
        this.error(`validateWiredVenue: user:${identityId} Venue IDs not found: ${missingVenueIds.join(', ')}`);
        Util.throwCustomError(
          404,
          ErrorMessage.VENUE_NOT_FOUND + `: ${missingVenueIds.join(', ')}`,
          ErrorCode.VENUE_NOT_FOUND
        );
      }

      // Validate all infraTypes exist and are active
      if (allInfraTypeIds.length === 0) {
        this.error(`validateWiredVenue: user:${identityId} No infraTypeIds found in wiredVenue entries`);
        Util.throwCustomError(
          400,
          ErrorMessage.INVALID_INFRATYPE_FOR_WIRED_VENUE,
          ErrorCode.INVALID_INFRATYPE_FOR_WIRED_VENUE
        );
      }
      const infraTypes = await this.infraTypeRepository.find({
        where: {
          infraTypeId: {inq: allInfraTypeIds}
        }
      });

      // Validate all infraTypes are of CATEGORY_AP (category = 1)
      const invalidCategoryInfraTypes = infraTypes.filter((it: any) => it.category === 2);
      if (invalidCategoryInfraTypes.length > 0) {
        this.error(`validateWiredVenue: user:${identityId} Wired venue association is only allowed for AP (category=1). Found infraType(s) with category=2: ${invalidCategoryInfraTypes.map((it: any) => it.infraTypeId).join(', ')}`);
        Util.throwCustomError(
          400,
          ErrorMessage.INVALID_INFRATYPE_FOR_WIRED_VENUE,
          ErrorCode.INVALID_INFRATYPE_FOR_WIRED_VENUE
        );
      }

      const infraTypeMap = new Map(infraTypes.map(it => [it.infraTypeId, it]));
      const missingInfraTypeIds = allInfraTypeIds.filter(id => !infraTypeMap.has(id));

      if (missingInfraTypeIds.length > 0) {
        this.error(`validateWiredVenue: user:${identityId} InfraType IDs not found: ${missingInfraTypeIds.join(', ')}`);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRATYPE_NOT_FOUND + `: ${missingInfraTypeIds.join(', ')}`,
          ErrorCode.INVALID_INFRATYPE
        );
      }

      // Validate port numbers for each infraType
      const invalidPorts: Array<{venueId: number, infraTypeId: number, portIds: number[], maxPorts: number}> = [];

      for (const venueItem of wiredVenue) {
        for (const infraTypeItem of venueItem.infraTypes) {
          const infraType = infraTypeMap.get(infraTypeItem.infraTypeId);
          const maxPorts = infraType?.downlinkPort || 0;

          // Validate port number is within valid range (1 to maxPorts)
          const badPorts = infraTypeItem.portIds.filter((portId: number) => portId < 1 || portId > maxPorts);
          if (badPorts.length > 0) {
            invalidPorts.push({
              venueId: venueItem.venueId,
              infraTypeId: infraTypeItem.infraTypeId,
              portIds: badPorts,
              maxPorts: maxPorts
            });
          }
        }
      }

      if (invalidPorts.length > 0) {
        const errorDetails = invalidPorts.map(p =>
          `Venue ${p.venueId}, InfraType ${p.infraTypeId}: port(s) ${p.portIds.join(', ')} is invalid (valid range: 1-${p.maxPorts})`
        ).join('; ');
        this.error(`validateWiredVenue: user:${identityId} Invalid port(s): ${errorDetails}`);
        Util.throwCustomError(
          400,
          `Invalid port(s): ${errorDetails}`,
          ErrorCode.INVALID_PORT
        );
      }

      this.info(`validateWiredVenue: user:${identityId} All wiredVenue entries validated successfully`);

    } catch (err) {
      this.error(
        `validateWiredVenue: user:${identityId} Error while validating wiredVenue: ${Util.stringifyError(err)}`
      );
      throw err;
    }
  }

  async validateWirelessInfrastructureBands(
    wirelessInfrastructure: any[],
    identityId: any,
    logPrefix: string = ''
  ): Promise<void> {
    try {
      if (!Array.isArray(wirelessInfrastructure) || wirelessInfrastructure.length === 0) {
        return;
      }

      this.infoWithPrefix(logPrefix, `validateWirelessInfrastructureBands: user:${identityId} Validating bands for ${wirelessInfrastructure.length} infrastructures`);

      // Extract all infraItemIds to fetch infrastructure data
      const infraItemIds = wirelessInfrastructure.map((inf: any) => inf.infraItemId);

      // Fetch infrastructure data to get infraTypeId for each infrastructure
      const infraData = await this.infrastructureRepository.find({
        where: {infraItemId: {inq: infraItemIds}, isActive: true}
      });


      // Create a map of infraItemId to infraTypeId for quick lookup
      const infraTypeMap = new Map(
        infraData.map((inf: any) => [inf.infraItemId, inf.infraTypeId])
      );

      // Validate bands for each wireless infrastructure
      const validationErrors: string[] = [];

      for (const wirelessInfra of wirelessInfrastructure) {
        const infraItemId = wirelessInfra.infraItemId;
        const requestedBands = wirelessInfra.bands || [];

        if (!Array.isArray(requestedBands) || requestedBands.length === 0) {
          validationErrors.push(`Infrastructure ${infraItemId}: No bands specified`);
          continue;
        }

        const infraTypeId = infraTypeMap.get(infraItemId);
        if (!infraTypeId) {
          validationErrors.push(`Infrastructure ${infraItemId}: InfraType not found`);
          continue;
        }

        // Fetch InfraType data to get supported bands
        const infraTypeData = await this.infraModelCache.get(infraTypeId);
        const supportedBands = infraTypeData?.bands || [];

        if (supportedBands.length === 0) {
          this.warnWithPrefix(logPrefix, `validateWirelessInfrastructureBands: Infrastructure ${infraItemId} (type ${infraTypeId}) has no supported bands defined`);
          continue;
        }

        // Check if all requested bands are supported
        const invalidBands = requestedBands.filter((band: string) => !supportedBands.includes(band));

        if (invalidBands.length > 0) {
          validationErrors.push(
            `Infrastructure ${infraItemId} (type ${infraTypeData?.infraType || infraTypeId}): ` +
            `Unsupported bands [${invalidBands.join(', ')}]. ` +
            `Supported bands: [${supportedBands.join(', ')}]`
          );
        }
      }

      // If there are validation errors, throw a custom error
      if (validationErrors.length > 0) {
        const errorMessage = `Band validation failed:\n${validationErrors.join('\n')}`;
        this.errorWithPrefix(logPrefix, `validateWirelessInfrastructureBands: ${errorMessage}`);
        Util.throwCustomError(
          400,
          ErrorMessage.INVALID_BAND_FOR_INFRA,
          ErrorCode.INVALID_BAND_FOR_INFRA
        );
      }

      this.infoWithPrefix(logPrefix, `validateWirelessInfrastructureBands: user:${identityId} All bands validated successfully`);

    } catch (err) {
      this.errorWithPrefix(logPrefix, `validateWirelessInfrastructureBands: user:${identityId} Error validating bands:`, err);
      throw err;
    }
  }

  async externalValidation(platformAdmin: any, configuration: any, wirelessInfrastructures: any, wirelessVenues: any, identityId: any) {
    try {

      this.info(`externalValidation: user:${identityId} platformAdmin:${platformAdmin} configuration ${JSON.stringify(configuration)}`)

      if (configuration.hasOwnProperty("wireless")) {
        if (configuration.wireless.hasOwnProperty('ieee80211k')) {
          if (configuration.wireless.ieee80211k.hasOwnProperty('band-config') && !platformAdmin) {
            Util.throwCustomError(
              403,
              ErrorMessage.INSUFFICIENT_SCOPE,
              ErrorCode.INSUFFICIENT_SCOPE
            );
          }
        }

        const present6G = this.is6GBandPresent(wirelessInfrastructures, wirelessVenues, `externalValidation: user:${identityId} `);
        if (configuration.wireless.hasOwnProperty("securityType") && configuration.wireless.securityType != "WPA3" && configuration.wireless.securityType != "WPA3-Transition") {


          if (present6G) {
            this.errorWithPrefix(`externalValidation: user:${identityId} Error: You cannot enable 6G Band in this network, as security type is ${configuration.wireless.securityType} and for 6G, security type should be WPA3 or WPA3-Transition`)
            Util.throwCustomError(
              400,
              ErrorMessage.G6_NOT_SUPPORTED,
              ErrorCode.G6_NOT_SUPPORTED
            );
          }
        }

        if (configuration.wireless.hasOwnProperty("networkType")) {

          if ((configuration.wireless.networkType === "PUBLIC") && present6G) {
            this.errorWithPrefix(
              `externalValidation: user:${identityId} Error: You cannot enable 6G Band in this network, as this network type is ${configuration.wireless.networkType}`
            );
            Util.throwCustomError(
              400,
              ErrorMessage.G6_NOT_SUPPORTED,
              ErrorCode.G6_NOT_SUPPORTED
            );
          }

        }

        await this.validateWirelessInfrastructureBands(wirelessInfrastructures, identityId, this.toString())
      };

    } catch (err) {
      this.error(
        `externalValidation: user:${identityId} Error while getting ids from mapping :  ${Util.stringifyError(err)}`
      );
      throw err;
    }
  }

  getIdsFromMapping(wirelessVenues: any, wirelessInfrastructures: any, identityId: any) {
    try {

      this.info(`getIdsFromMapping: user:${identityId} wirelessVenues ${JSON.stringify(wirelessVenues)} wirelessInfrastructures: ${JSON.stringify(wirelessInfrastructures)}`)

      let venues: any[] = [];
      let infras: any[] = [];


      if (!wirelessVenues || (Array.isArray(wirelessVenues) && !wirelessVenues.length)) {
        venues = [];
      } else {
        venues = Array.from(new Set((Array.isArray(wirelessVenues) ? wirelessVenues : [])
          .map((i: any) => i?.venueId)
          .filter((id: any) => Number.isInteger(id) && id > 0)));
      }


      if (!wirelessInfrastructures || (Array.isArray(wirelessInfrastructures) && !wirelessInfrastructures.length)) {
        infras = [];
      } else {
        infras = Array.from(new Set((Array.isArray(wirelessInfrastructures) ? wirelessInfrastructures : [])
          .map((i: any) => i?.infraItemId)
          .filter((id: any) => Number.isInteger(id) && id > 0)));
      }


      this.info(`getIdsFromMapping: user:${identityId} venues ${JSON.stringify(venues)} infras: ${JSON.stringify(infras)}`)

      return {vIds: venues, infraIds: infras};

    } catch (err) {
      this.error(
        `getIdsFromMapping: user:${identityId} Error while getting ids from mapping :  ${Util.stringifyError(err)}`
      );
    }
  }

  async validateUplinkPorts(networkServiceType: any, wiredInfrastructure: any, identityId: any, logPrefix: string = '', isRemoval: boolean = false) {
    try {

      this.infoWithPrefix(logPrefix, `validateUplinkPorts: user:${identityId} isRemoval: ${isRemoval} networkServiceType: ${networkServiceType} wiredInfrastructure: ${JSON.stringify(wiredInfrastructure)}`)

      if (!wiredInfrastructure || (Array.isArray(wiredInfrastructure) && !wiredInfrastructure.length)) {
        this.infoWithPrefix(logPrefix, `validateUplinkPorts: user:${identityId} No wiredInfrastructure provided, skipping uplink port validation`)
        return;
      }

      let ids = this.getIdsFromMapping([], wiredInfrastructure, identityId);

      this.infoWithPrefix(logPrefix, `validateUplinkPorts: user:${identityId} ids: ${JSON.stringify(ids)}`)

      if (ids?.infraIds.length === 0) {
        this.errorWithPrefix(logPrefix, `validateUplinkPorts: user:${identityId} Error: No infra ids found in wiredInfrastructure`);
        return;
      }

      const uplinkInfo = await this.apiClient.interMicroServiceCall({method: 'POST', url: `${process.env.TELEMETRY_URL}/infra-uplink-info`, data: {infraIds: ids?.infraIds}});

      this.infoWithPrefix(logPrefix, `validateUplinkPorts: user:${identityId} uplinkInfo: ${JSON.stringify(uplinkInfo)}`);

      if (uplinkInfo.data) {

        let uplinkData = uplinkInfo.data;
        this.infoWithPrefix(logPrefix, `validateUplinkPorts: user:${identityId} uplinkData: ${JSON.stringify(uplinkData)}`);

        // Build a map of infraItemId -> Set of uplink portIds (extracted from port names)
        const infraUplinkPortIdsMap = new Map<number, Set<number>>();

        if (uplinkData.infrastructures && Array.isArray(uplinkData.infrastructures)) {
          uplinkData.infrastructures.forEach((infra: any) => {
            if (infra.infraItemId && Array.isArray(infra.ports)) {
              const portIdSet = new Set<number>();
              infra.ports.forEach((port: string) => {
                // Extract number from port name (e.g., "ethernet0" -> 0) and add 1 to get portId
                const match = port.toLowerCase().match(/ethernet(\d+)/);
                if (match) {
                  const portId = parseInt(match[1], 10) + 1; // ethernet0 -> portId 1, ethernet1 -> portId 2
                  portIdSet.add(portId);
                }
              });
              this.infoWithPrefix(logPrefix, `validateUplinkPorts: user:${identityId} infraItemId: ${infra.infraItemId}, uplink portIds: ${JSON.stringify(Array.from(portIdSet))}`);
              infraUplinkPortIdsMap.set(infra.infraItemId, portIdSet);
            }
          });
        }

        this.infoWithPrefix(logPrefix, `validateUplinkPorts: user:${identityId} Uplink portIds map: ${JSON.stringify(Array.from(infraUplinkPortIdsMap.entries()))}`)

        // Removal rule applies to built-in (FABRIC/AP_UPLINK) networks; associate rule applies to access networks.
        const ruleApplies = isRemoval
          ? BUILT_NETWORK_TYPES.includes(networkServiceType)
          : ACCESS_NETWORK_SERVICE_TYPES.includes(networkServiceType) && !BUILT_NETWORK_TYPES.includes(networkServiceType);

        if (!ruleApplies) {
          this.infoWithPrefix(logPrefix, `validateUplinkPorts: user:${identityId} Validation skipped - networkServiceType ${networkServiceType} not subject to ${isRemoval ? 'removal' : 'associate'} rule`);
          return;
        }

        const invalidConfigurations: string[] = [];

        // Validate each infrastructure in wiredInfrastructure
        for (const wiredInfra of wiredInfrastructure) {
          const infraItemId = wiredInfra.infraItemId;
          const uplinkPortIds = infraUplinkPortIdsMap.get(infraItemId);

          if (!uplinkPortIds || uplinkPortIds.size === 0) {
            this.debugWithPrefix(logPrefix, `validateUplinkPorts: user:${identityId} No uplink ports found for infraItemId: ${infraItemId}`);
            continue;
          }

          if (wiredInfra.portIds && Array.isArray(wiredInfra.portIds)) {
            for (const portId of wiredInfra.portIds) {
              if (uplinkPortIds.has(parseInt(portId))) {
                if (isRemoval) {
                  invalidConfigurations.push(
                    `Infrastructure ${infraItemId}: Cannot remove uplink port 'Port ${portId}' (portId: ${portId}) from ${networkServiceType} network. Uplink ports must remain associated with a built-in network.`
                  );
                } else {
                  invalidConfigurations.push(
                    `Infrastructure ${infraItemId}: Cannot configure Access Network on uplink port 'Port ${portId}' (portId: ${portId}). Uplink ports must be configured with Fabric Network only.`
                  );
                }
              }
            }
          }
        }

        if (invalidConfigurations.length > 0) {
          const errorMessage = `Uplink port validation failed:\n${invalidConfigurations.join('\n')}`;
          this.errorWithPrefix(logPrefix, `validateUplinkPorts: user:${identityId} ${errorMessage}`);
          Util.throwCustomError(
            400,
            isRemoval ? ErrorMessage.UPLINK_PORT_REMOVAL_NOT_ALLOWED : ErrorMessage.UPLINK_PORT_CONFIGURATION_INVALID,
            isRemoval ? ErrorCode.UPLINK_PORT_REMOVAL_NOT_ALLOWED : ErrorCode.UPLINK_PORT_CONFIGURATION_INVALID
          );
        }

        this.infoWithPrefix(logPrefix, `validateUplinkPorts: user:${identityId} Validation passed - uplink ports correctly configured`);

      } else {
        this.errorWithPrefix(logPrefix, `validateUplinkPorts: user:${identityId} Error: No uplink info found for infra ids: ${JSON.stringify(ids?.infraIds)}`);
        Util.throwCustomError(
          400,
          ErrorMessage.NO_UPLINK_PORT_INFO_FOUND,
          ErrorCode.NO_UPLINK_PORT_INFO_FOUND
        );
      }


    } catch (err) {
      this.errorWithPrefix(logPrefix, `validateUplinkPorts: user:${identityId} Error while validating uplink ports :  `, err)
      Util.throwInternalError(err);
    }
  }



  /**
   * Validates that removing ports from a Fabric network won't orphan switches.
   * Each switch must have at least one Fabric network assignment.
   *
   * Only validates when ALL ports are being removed from a switch on this network.
   * Removing some ports while leaving others is allowed.
   *
   * @param networkId The ID of the Fabric network being modified
   * @param wiredDelete Array of {infraItemId, portIds[]} being removed from this network
   * @param identityId User identity for logging
   * @param logPrefix Optional prefix for log messages
   */
  async validateBuiltInNetworkRemoval(
    networkId: number,
    wiredDelete: any[],
    identityId: any,
    logPrefix: string = ''
  ) {
    try {
      this.infoWithPrefix(logPrefix, `validateBuiltInNetworkRemoval: user:${identityId} networkId: ${networkId} wiredDelete: ${JSON.stringify(wiredDelete)}`);

      if (!wiredDelete || !Array.isArray(wiredDelete) || wiredDelete.length === 0) {
        this.infoWithPrefix(logPrefix, `validateBuiltInNetworkRemoval: user:${identityId} No ports to remove, skipping validation`);
        return;
      }

      // Extract unique infrastructure IDs from wiredDelete
      const infraItemIds = [...new Set(wiredDelete.map((item: any) => item.infraItemId))];

      this.infoWithPrefix(logPrefix, `validateBuiltInNetworkRemoval: user:${identityId} Checking ${infraItemIds.length} infrastructure(s) for Built-in network assignments`);

      // For each infrastructure, check if ALL ports are being removed and if it will be orphaned
      const orphanedSwitches: string[] = [];

      for (const infraItemId of infraItemIds) {
        // Get all current ports for this infrastructure on the current network
        const currentPortsQuery = `
          SELECT port_id
          FROM public."WiredPortNetworkMapping"
          WHERE infra_item_id = $1 AND network_id = $2
        `;
        const currentPorts = await this.infrastructureRepository.execute(
          currentPortsQuery,
          [infraItemId, networkId]
        );

        const currentPortIds = new Set(currentPorts.map((row: any) => Number(row.port_id)));

        // Get ports being deleted for this infrastructure
        const deleteItem = wiredDelete.find((item: any) => item.infraItemId === infraItemId);
        const deletingPortIds = new Set(
          (deleteItem?.portIds || []).map((portId: any) => Number(portId))
        );

        // Check if ALL ports are being removed
        const allPortsBeingRemoved = currentPortIds.size > 0 &&
          currentPortIds.size === deletingPortIds.size &&
          [...currentPortIds].every(portId => deletingPortIds.has(portId));

        if (!allPortsBeingRemoved) {
          // Some ports remain on this network, so switch won't be orphaned
          this.debugWithPrefix(
            logPrefix,
            `validateBuiltInNetworkRemoval: user:${identityId} infraItemId: ${infraItemId} - keeping ${currentPortIds.size - deletingPortIds.size} port(s) on this network, no validation needed`
          );
          continue;
        }

        this.debugWithPrefix(
          logPrefix,
          `validateBuiltInNetworkRemoval: user:${identityId} infraItemId: ${infraItemId} - ALL ${currentPortIds.size} port(s) being removed, checking for other Built-in networks`
        );

        // All ports are being removed from this network, check if there are other Built-in networks
        const otherBuiltInNetworksQuery = `
          SELECT DISTINCT n.network_id, n.network_name
          FROM public."WiredPortNetworkMapping" wpnm
          INNER JOIN public."Network" n ON wpnm.network_id = n.network_id
          WHERE wpnm.infra_item_id = $1
            AND n.network_service_type IN ('AP_UPLINK', 'FABRIC')
            AND n.is_active = true
            AND wpnm.network_id != $2
        `;

        const otherBuiltInNetworks = await this.infrastructureRepository.execute(
          otherBuiltInNetworksQuery,
          [infraItemId, networkId]
        );

        this.debugWithPrefix(
          logPrefix,
          `validateBuiltInNetworkRemoval: user:${identityId} infraItemId: ${infraItemId} has ${otherBuiltInNetworks.length} other Built-in network(s)`
        );

        // If no other Built-in networks exist for this switch, it will be orphaned
        if (otherBuiltInNetworks.length === 0) {
          // Get infrastructure name for better error messaging
          const infraQuery = `
            SELECT infra_display_name
            FROM public."Infrastructure"
            WHERE infra_item_id = $1
          `;
          const infraResult = await this.infrastructureRepository.execute(infraQuery, [infraItemId]);
          const infraName = infraResult.length > 0 ? infraResult[0].infra_display_name : `ID: ${infraItemId}`;

          orphanedSwitches.push(`Switch '${infraName}' (infraItemId: ${infraItemId})`);
        }
      }

      // If any switches would be orphaned, throw an error
      if (orphanedSwitches.length > 0) {
        const errorMessage = `Cannot remove all Built-in network assignments. The following switch(es) must have at least one Built-in network: ${orphanedSwitches.join(', ')}`;
        this.errorWithPrefix(logPrefix, `validateBuiltInNetworkRemoval: user:${identityId} ${errorMessage}`);
        Util.throwCustomError(
          400,
          errorMessage,
          ErrorCode.ATLEAST_ONE_FABRIC_PORT_REQUIRED
        );
      }

      this.infoWithPrefix(logPrefix, `validateBuiltInNetworkRemoval: user:${identityId} Validation passed - all switches will retain Built-in network connectivity`);
    } catch (err) {
      this.errorWithPrefix(logPrefix, `validateBuiltInNetworkRemoval: user:${identityId} Error while validating Built-in network removal: `, err);
      throw err;
    }
  }

  async validateExternalServer(network: any, identityId: any, logPrefix: string = '') {
    try {

      this.infoWithPrefix(logPrefix, `validateExternalServer: user:${identityId} network: ${JSON.stringify(network)}`)

      if (!network.configuration.radSec) {

        if (!network.configuration.radius) {
          this.errorWithPrefix(logPrefix, `validateExternalServer: user:${identityId} Error: radius is required`)
          Util.throwCustomError(
            422,
            ErrorMessage.RADIUS_REQUIRED,
            ErrorCode.RADIUS_REQUIRED
          );
        }
        if (
          !RADIUS_REGEX.test(
            network.configuration.radius
          )
        ) {
          this.errorWithPrefix(logPrefix, `validateExternalServer: user:${identityId} Error: radius is invalid ${network.configuration.radius}`)
          Util.throwCustomError(
            422,
            ErrorMessage.INVALID_RADIUS_HOST,
            ErrorCode.INVALID_RADIUS_HOST
          );
        }
        if (!network.configuration.AuthPort) {
          this.errorWithPrefix(logPrefix, `validateExternalServer: user:${identityId} Error: AuthPort is required`)
          Util.throwCustomError(
            422,
            ErrorMessage.AUTHORIZATION_PORT_REQUIRED,
            ErrorCode.AUTHORIZATION_PORT_REQUIRED
          );
        }
        // if (!network.configuration.AccPort) {
        //   this.errorWithPrefix(logPrefix,`validateExternalServer: user:${identityId} Error: AccPort is required`)
        //   Util.throwCustomError(
        //     422,
        //     ErrorMessage.ACCOUNTING_PORT_REQUIRED,
        //     ErrorCode.ACCOUNTING_PORT_REQUIRED
        //   );
        // }
        if (!network.configuration.secret) {
          this.errorWithPrefix(logPrefix, `validateExternalServer: user:${identityId} Error: secret is required`)
          Util.throwCustomError(
            422,
            ErrorMessage.RADIUS_SECRET_REQUIRED,
            ErrorCode.RADIUS_SECRET_REQUIRED
          );
        }

      }

      if (network.configuration.enable_COA) {
        if (!network.configuration.COA_host) {
          this.errorWithPrefix(logPrefix, `validateExternalServer: user:${identityId} Error: COA_host is required`)
          Util.throwCustomError(
            422,
            ErrorMessage.COA_CONFIG_REQUIRED,
            ErrorCode.COA_CONFIG_REQUIRED
          );
        }
        if (!network.configuration.COA_port) {
          this.errorWithPrefix(logPrefix, `validateExternalServer: user:${identityId} Error: COA_port is required`)
          Util.throwCustomError(
            422,
            ErrorMessage.COA_CONFIG_REQUIRED,
            ErrorCode.COA_CONFIG_REQUIRED
          );
        }
        if (!network.configuration.COA_secret) {
          this.errorWithPrefix(logPrefix, `validateExternalServer: user:${identityId} Error: COA_secret is required`)
          Util.throwCustomError(
            422,
            ErrorMessage.COA_CONFIG_REQUIRED,
            ErrorCode.COA_CONFIG_REQUIRED
          );
        }
      }

    } catch (err) {
      this.errorWithPrefix(logPrefix, `validateExternalServer: user:${identityId} Error while validating external server :  `, err)
      Util.throwInternalError(err);
    }
  }

  async validatePassPhraseNetwork(network: any, identityId: any, logPrefix: string = '') {
    try {

      this.infoWithPrefix(logPrefix, `validatePassPhraseNetwork: user:${identityId} network: ${JSON.stringify(network)}`)

      if (!network.configuration.securityType) {
        this.errorWithPrefix(logPrefix, `validatePassPhraseNetwork: user:${identityId} Error: securityType is required`)
        Util.throwCustomError(
          422,
          ErrorMessage.SECURITY_TYPE_REQUIRED,
          ErrorCode.SECURITY_TYPE_REQUIRED
        );
      }

      if (network.configuration.securityType != "WPA3" && network.configuration.securityType != "WPA3-Transition") {
        const present6G = await this.profileUtil.G6Present(
          network.configuration.wifiBands,
          logPrefix
        );

        if (present6G) {
          this.errorWithPrefix(logPrefix, `validatePassPhraseNetwork: user:${identityId} Error: You cannot enable 6G Band in this network, as security type is ${network.configuration.securityType} and for 6G, security type should be WPA3 or WPA3-Transition`)
          Util.throwCustomError(
            400,
            ErrorMessage.G6_NOT_SUPPORTED,
            ErrorCode.G6_NOT_SUPPORTED
          );
        }
      }


      if (!network.configuration.aaaMacAuth) {
        if (network.configuration.radius) {
          this.errorWithPrefix(logPrefix, `validatePassPhraseNetwork: user:${identityId} Error: Radius is not required as aaaMacAuth is false`)
          Util.throwCustomError(
            422,
            ErrorMessage.RADIUS_NOT_REQUIRED,
            ErrorCode.RADIUS_NOT_REQUIRED
          );
        }
      }

      if (!network.configuration.password) {
        this.errorWithPrefix(logPrefix, `validatePassPhraseNetwork: user:${identityId} Error: Password is required`)
        Util.throwCustomError(
          422,
          ErrorMessage.PASSWORD_REQUIRED,
          ErrorCode.PASSWORD_REQUIRED
        );
      }

      if (network.configuration.securityType === "WPA3") {
        if (network.configuration.ieee80211w !== "required") {
          this.errorWithPrefix(logPrefix, `validatePassPhraseNetwork: user:${identityId} Error: Invalid ieee80211w '${network.configuration.ieee80211w}' parameter sent with security type '${network.configuration.securityType}'`)
          Util.throwCustomError(
            422,
            ErrorMessage.INVALID_80211W,
            ErrorCode.INVALID_80211W
          );
        }
      }

      if (network.configuration.securityType === "WPA3-Transition") {
        if (network.configuration.ieee80211w === "disabled") {
          this.errorWithPrefix(logPrefix, `validatePassPhraseNetwork: user:${identityId} Error: Invalid ieee80211w '${network.configuration.ieee80211w}' parameter sent with security type '${network.configuration.securityType}'`)
          Util.throwCustomError(
            422,
            ErrorMessage.INVALID_80211W,
            ErrorCode.INVALID_80211W
          );
        }
      }

      if (network.configuration.aaaMacAuth) {

        await this.validateExternalServer(network, identityId, logPrefix);

      }




    } catch (err) {
      this.errorWithPrefix(logPrefix, `validatePassPhraseNetwork: user:${identityId} Error validating passphrase network : `, err)
      Util.throwInternalError(err);
    }
  }

  async validateOpenNetwork(network: any, identityId: any, logPrefix: string = '') {
    try {

      this.infoWithPrefix(logPrefix, `validateOpenNetwork: user:${identityId} network: ${JSON.stringify(network)}`)

      if (!network.configuration.aaaMacAuth) {
        if (network.configuration.radius) {
          this.errorWithPrefix(logPrefix, `validateOpenNetwork: user:${identityId} Error: radius is not required as aaaMacAuth is false`)
          Util.throwCustomError(
            422,
            ErrorMessage.RADIUS_NOT_REQUIRED,
            ErrorCode.RADIUS_NOT_REQUIRED
          );
        }
      }

      if (network.configuration.password) {
        this.errorWithPrefix(logPrefix, `validateOpenNetwork: user:${identityId} Error: Open Network doesn't has passwords`)
        Util.throwCustomError(
          422,
          ErrorMessage.PASSWORD_NOT_REQUIRED,
          ErrorCode.PASSWORD_NOT_REQUIRED
        );
      }

      if (network.configuration.aaaMacAuth) {

        await this.validateExternalServer(network, identityId, logPrefix);

      }


    } catch (err) {
      this.errorWithPrefix(logPrefix, `validateOpenNetwork: user:${identityId} Error validating open network : `, err)
      Util.throwInternalError(err);
    }
  }

  async validateExternalServerV2(network: any, identityId: any, logPrefix: string = '') {
    try {

      this.infoWithPrefix(logPrefix, `validateExternalServerV2: user:${identityId} network: ${JSON.stringify(network)}`)

      if (!network?.radSec) {

        if (!network?.radius) {
          this.errorWithPrefix(logPrefix, `validateExternalServer: user:${identityId} Error: radius is required`)
          Util.throwCustomError(
            422,
            ErrorMessage.RADIUS_REQUIRED,
            ErrorCode.RADIUS_REQUIRED
          );
        }
        if (
          !RADIUS_REGEX.test(
            network?.radius
          )
        ) {
          this.errorWithPrefix(logPrefix, `validateExternalServerV2: user:${identityId} Error: radius is invalid ${network?.radius}`)
          Util.throwCustomError(
            422,
            ErrorMessage.INVALID_RADIUS_HOST,
            ErrorCode.INVALID_RADIUS_HOST
          );
        }
        if (!network?.AuthPort) {
          this.errorWithPrefix(logPrefix, `validateExternalServerV2: user:${identityId} Error: AuthPort is required`)
          Util.throwCustomError(
            422,
            ErrorMessage.AUTHORIZATION_PORT_REQUIRED,
            ErrorCode.AUTHORIZATION_PORT_REQUIRED
          );
        }

        if (!network?.secret) {
          this.errorWithPrefix(logPrefix, `validateExternalServerV2: user:${identityId} Error: secret is required`)
          Util.throwCustomError(
            422,
            ErrorMessage.RADIUS_SECRET_REQUIRED,
            ErrorCode.RADIUS_SECRET_REQUIRED
          );
        }

      }

      if (network?.enable_COA) {
        if (!network?.COA_host) {
          this.errorWithPrefix(logPrefix, `validateExternalServerV2: user:${identityId} Error: COA_host is required`)
          Util.throwCustomError(
            422,
            ErrorMessage.COA_CONFIG_REQUIRED,
            ErrorCode.COA_CONFIG_REQUIRED
          );
        }
        if (!network?.COA_port) {
          this.errorWithPrefix(logPrefix, `validateExternalServerV2: user:${identityId} Error: COA_port is required`)
          Util.throwCustomError(
            422,
            ErrorMessage.COA_CONFIG_REQUIRED,
            ErrorCode.COA_CONFIG_REQUIRED
          );
        }
        if (!network?.COA_secret) {
          this.errorWithPrefix(logPrefix, `validateExternalServerV2: user:${identityId} Error: COA_secret is required`)
          Util.throwCustomError(
            422,
            ErrorMessage.COA_CONFIG_REQUIRED,
            ErrorCode.COA_CONFIG_REQUIRED
          );
        }
      }

    } catch (err) {
      this.errorWithPrefix(logPrefix, `validateExternalServerV2: user:${identityId} Error while validating external server :  `, err)
      Util.throwInternalError(err);
    }
  }

  async validatePassPhraseNetworkV2(network: any, identityId: any, logPrefix: string = '') {
    try {

      this.infoWithPrefix(logPrefix, `validatePassPhraseNetworkV2: user:${identityId} network: ${JSON.stringify(network)}`)

      if (!network?.securityType) {
        this.errorWithPrefix(logPrefix, `validatePassPhraseNetworkV2: user:${identityId} Error: securityType is required`)
        Util.throwCustomError(
          422,
          ErrorMessage.SECURITY_TYPE_REQUIRED,
          ErrorCode.SECURITY_TYPE_REQUIRED
        );
      }


      if (!network?.aaaMacAuth) {
        if (network?.aaa && network?.aaa?.radius) {
          this.errorWithPrefix(logPrefix, `validatePassPhraseNetworkV2: user:${identityId} Error: Radius is not required as aaaMacAuth is false`)
          Util.throwCustomError(
            422,
            ErrorMessage.RADIUS_NOT_REQUIRED,
            ErrorCode.RADIUS_NOT_REQUIRED
          );
        }
      }

      if (!network?.password) {
        this.errorWithPrefix(logPrefix, `validatePassPhraseNetworkV2: user:${identityId} Error: Password is required`)
        Util.throwCustomError(
          422,
          ErrorMessage.PASSWORD_REQUIRED,
          ErrorCode.PASSWORD_REQUIRED
        );
      }

      if (network?.securityType === "WPA3") {
        if (network?.ieee80211w !== "required") {
          this.errorWithPrefix(logPrefix, `validatePassPhraseNetworkV2: user:${identityId} Error: Invalid ieee80211w '${network.configuration.ieee80211w}' parameter sent with security type '${network.configuration.securityType}'`)
          Util.throwCustomError(
            422,
            ErrorMessage.INVALID_80211W,
            ErrorCode.INVALID_80211W
          );
        }
      }

      if (network?.securityType === "WPA3-Transition") {
        if (network?.ieee80211w === "disabled") {
          this.errorWithPrefix(logPrefix, `validatePassPhraseNetworkV2: user:${identityId} Error: Invalid ieee80211w '${network.configuration.ieee80211w}' parameter sent with security type '${network.configuration.securityType}'`)
          Util.throwCustomError(
            422,
            ErrorMessage.INVALID_80211W,
            ErrorCode.INVALID_80211W
          );
        }
      }

      if (network?.aaaMacAuth) {
        await this.validateExternalServerV2(network?.aaa, identityId, logPrefix);
      }


    } catch (err) {
      this.errorWithPrefix(logPrefix, `validatePassPhraseNetworkV2: user:${identityId} Error validating passphrase network : `, err)
      Util.throwInternalError(err);
    }
  }

  async validateOpenNetworkV2(network: any, identityId: any, logPrefix: string = '') {
    try {

      this.infoWithPrefix(logPrefix, `validateOpenNetworkV2: user:${identityId} network: ${JSON.stringify(network)}`)

      if (!network?.aaaMacAuth) {
        if (network?.aaa && network?.aaa?.radius) {
          this.errorWithPrefix(logPrefix, `validateOpenNetworkV2: user:${identityId} Error: radius is not required as aaaMacAuth is false`)
          Util.throwCustomError(
            422,
            ErrorMessage.RADIUS_NOT_REQUIRED,
            ErrorCode.RADIUS_NOT_REQUIRED
          );
        }
      }

      if (network?.password) {
        this.errorWithPrefix(logPrefix, `validateOpenNetworkV2: user:${identityId} Error: Open Network doesn't has passwords`)
        Util.throwCustomError(
          422,
          ErrorMessage.PASSWORD_NOT_REQUIRED,
          ErrorCode.PASSWORD_NOT_REQUIRED
        );
      }

      if (network?.aaaMacAuth) {
        await this.validateExternalServerV2(network?.aaa, identityId, logPrefix);

      }


    } catch (err) {
      this.errorWithPrefix(logPrefix, `validateOpenNetworkV2: user:${identityId} Error validating open network : `, err)
      Util.throwInternalError(err);
    }
  }

  /**
   * Validates trustedPort and edgePort security setting restrictions for built-in networks
   * @param network - Network configuration being created or updated
   * @param existingNetwork - Existing network (for updates), undefined for creates
   * @param networkId - Network ID (for logging in updates)
   * @param logPrefix - Log prefix for logging
   */
  validateTrustedPortRestriction(
    network: any,
    existingNetwork: any | undefined,
    networkId: number | undefined,
    logPrefix: any,
  ): void {
    const hasTrustedPortProperty = network?.configuration?.wired?.securitySettings?.hasOwnProperty('trustedPort');
    const hasEdgePortProperty = network?.configuration?.wired?.securitySettings?.hasOwnProperty('edgePort');

    if (!hasTrustedPortProperty && !hasEdgePortProperty) {
      return;
    }

    // For update operations: prevent setting/changing trustedPort and edgePort on non-built-in networks
    if (existingNetwork) {
      // Validate trustedPort changes
      if (hasTrustedPortProperty) {
        const existingTrustedPort = existingNetwork?.configuration?.wired?.securitySettings?.trustedPort;
        const newTrustedPort = network?.configuration?.wired?.securitySettings?.trustedPort;
        const trustedPortChanged = existingTrustedPort !== newTrustedPort;

        if (trustedPortChanged && !existingNetwork.builtIn) {
          this.errorWithPrefix(logPrefix,`Error: Cannot set trustedPort for non-built-in network ${networkId}`);
          Util.throwCustomError(400, ErrorMessage.BUILT_IN_SECURITY_RESTRICTION, ErrorCode.BUILT_IN_SECURITY_RESTRICTION);
        }
      }

      // Validate edgePort changes
      if (hasEdgePortProperty) {
        const existingEdgePort = existingNetwork?.configuration?.wired?.securitySettings?.edgePort;
        const newEdgePort = network?.configuration?.wired?.securitySettings?.edgePort;
        const edgePortChanged = existingEdgePort !== newEdgePort;

        if (edgePortChanged && !existingNetwork.builtIn) {
            this.errorWithPrefix(logPrefix,`Error: Cannot set edgePort for non-built-in network ${networkId}`);
            Util.throwCustomError(400, ErrorMessage.BUILT_IN_SECURITY_RESTRICTION, ErrorCode.BUILT_IN_SECURITY_RESTRICTION);
        }
      }
    }else{
      // For create operations: trustedPort and edgePort can never be set (networks are never built-in on create)
      if (hasTrustedPortProperty) {
        this.errorWithPrefix(logPrefix,`Error: Cannot set trustedPort for non-built-in network`);
        Util.throwCustomError(400, ErrorMessage.BUILT_IN_SECURITY_RESTRICTION, ErrorCode.BUILT_IN_SECURITY_RESTRICTION);
      }
      if (hasEdgePortProperty) {
        this.errorWithPrefix(logPrefix,`Error: Cannot set edgePort for non-built-in network`);
        Util.throwCustomError(400, ErrorMessage.BUILT_IN_SECURITY_RESTRICTION, ErrorCode.BUILT_IN_SECURITY_RESTRICTION);
      }
    }

  }

  async validateDuplicateNetworkName(networkName: string, orgId: number, identId: any, logPrefix: string = '', excludeNetworkId?: number) {
    try {
      this.infoWithPrefix(logPrefix, `validateDuplicateNetworkName: user:${identId} networkName: ${networkName} orgId: ${orgId} excludeNetworkId: ${excludeNetworkId}`);

      const whereClause: any = {
        networkName: networkName,
        orgId: orgId,
        isActive: true,
      };

      if (excludeNetworkId) {
        whereClause.networkId = {neq: excludeNetworkId};
      }

      const existingNetwork = await this.networkRepository.findOne({where: whereClause});

      if (existingNetwork) {
        this.errorWithPrefix(logPrefix, `validateDuplicateNetworkName: user:${identId} Error: Network name '${networkName}' already exists in org ${orgId}`);
        Util.throwCustomError(
          409,
          ErrorMessage.DUPLICATE_NETWORK_NAME,
          ErrorCode.DUPLICATE_NETWORK_NAME
        );
      }
    } catch (err) {
      this.errorWithPrefix(logPrefix, `validateDuplicateNetworkName: user:${identId} Error: `, err);
      Util.throwInternalError(err);
    }
  }

  async validateIgmpSettings(igmpSettings: any, identityId: any, logPrefix: string = '') {
    try {
      this.infoWithPrefix(logPrefix, `validateIgmpSettings: user:${identityId} igmpSettings: ${JSON.stringify(igmpSettings)}`);

      if (!igmpSettings?.enable) {
        // IGMP not enabled, skip validation
        return;
      }

      const queryIntervalSec = igmpSettings.igmp?.queryIntervalSec;
      const maxResponseTimeSec = igmpSettings.igmp?.maxResponseTimeSec;


      // Validate: maxResponseTimeSec must be less than queryIntervalSec
      if (maxResponseTimeSec >= queryIntervalSec) {
        this.errorWithPrefix(
          logPrefix,
          `validateIgmpSettings: user:${identityId} Error: Max response time (${maxResponseTimeSec}s) must be less than query interval (${queryIntervalSec}s)`
        );
        Util.throwCustomError(
          422,
          ErrorMessage.INVALID_IGMP_SETTINGS,
          ErrorCode.INVALID_IGMP_SETTINGS
        );
      }

      this.infoWithPrefix(logPrefix, `validateIgmpSettings: user:${identityId} IGMP settings validated successfully`);

    } catch (err) {
      this.errorWithPrefix(logPrefix, `validateIgmpSettings: user:${identityId} Error validating IGMP settings: `, err);
      Util.throwInternalError(err);
    }
  }

  async validateWiredNetworkConfiguration(wiredConfiguration: any, networkServiceType: any, identId: any, logPrefix: string = '') {

    try {
      this.infoWithPrefix(logPrefix, `validateWiredNetworkConfiguration: user:${identId} network: ${JSON.stringify(wiredConfiguration)}`);

      if (ACCESS_NETWORK_SERVICE_TYPES.includes(networkServiceType)) {
        if (!wiredConfiguration.hasOwnProperty("settings")) {
          this.errorWithPrefix(logPrefix, `validateWiredNetworkConfiguration: user:${identId} Error: settings is required for access network types`)
          Util.throwCustomError(
            422,
            ErrorMessage.INVALID_ACCESS_NETWORK_PROPERTIES,
            ErrorCode.INVALID_ACCESS_NETWORK_PROPERTIES
          );
        }

        let settings = wiredConfiguration.settings;

        if (!settings.hasOwnProperty("link") || !settings.hasOwnProperty("poe") || !settings.hasOwnProperty("lldp") || !settings.hasOwnProperty("dhcpRelay") || !settings.hasOwnProperty("igmp")) {
          this.errorWithPrefix(logPrefix, `validateWiredNetworkConfiguration: user:${identId} Error: link, poe, lldp, dhcpRelay, igmp are required in settings for access network types`)
          Util.throwCustomError(
            422,
            ErrorMessage.INVALID_ACCESS_NETWORK_PROPERTIES,
            ErrorCode.INVALID_ACCESS_NETWORK_PROPERTIES
          );
        }

        // Validate IGMP settings
        if (settings.igmp) {
          await this.validateIgmpSettings(settings.igmp, identId, logPrefix);
        }
      } else {
        this.errorWithPrefix(logPrefix, `validateWiredNetworkConfiguration: user:${identId} Error: Invalid network service type for wired network`)
        if (wiredConfiguration.hasOwnProperty("settings")) {
          this.errorWithPrefix(logPrefix, `validateWiredNetworkConfiguration: user:${identId} Error: settings is not required for trunk network types`)
          Util.throwCustomError(
            422,
            ErrorMessage.INVALID_NETWORK_PROPERTIES,
            ErrorCode.INVALID_NETWORK_PROPERTIES
          );
        }
      }



    } catch (e) {
      this.errorWithPrefix(
        logPrefix,
        `validateWirelessNetworkConfiguration: user:${identId} Error while validating request : `, e
      );
      Util.throwInternalError(e);
    }
  }

  async validateWirelessNetworkConfiguration(wirelessConfiguration: any, networkServiceType: any, identId: any, logPrefix: string = '') {

    try {
      this.infoWithPrefix(logPrefix, `validateWirelessNetworkConfiguration: user:${identId} network: ${JSON.stringify(wirelessConfiguration)}`);

      if (!wirelessConfiguration?.ssid) {

        this.errorWithPrefix(logPrefix, `validateWirelessNetworkConfiguration: user:${identId} Error: ssid is required`)
        Util.throwCustomError(
          422,
          ErrorMessage.SSID_REQUIRED,
          ErrorCode.SSID_REQUIRED
        );

      }

      if (!wirelessConfiguration?.networkType) {
        this.errorWithPrefix(logPrefix, `validateWirelessNetworkConfiguration: user:${identId} Error: networkType is required`)
        Util.throwCustomError(
          422,
          ErrorMessage.NETWORK_TYPE_REQUIRED,
          ErrorCode.NETWORK_TYPE_REQUIRED
        );
      }

      if (wirelessConfiguration?.networkType === WIRELESS_NETWORK_TYPES_NAME_MAPPING.MPSK_SERVICE && networkServiceType != 'PERSONAL_AREA_NETWORK') {
        this.errorWithPrefix(logPrefix, `validateWirelessNetworkConfiguration: user:${identId} Error: ${ErrorMessage.MPSK_SERVICE_NOT_SUPPORTED}`);
        Util.throwCustomError(
          422,
          ErrorMessage.MPSK_SERVICE_NOT_SUPPORTED,
          ErrorCode.MPSK_SERVICE_NOT_SUPPORTED
        );
      }

      if (!wirelessConfiguration?.clientIsolation) {
        this.errorWithPrefix(logPrefix, `validateWirelessNetworkConfiguration: user:${identId} Error: clientIsolation is required`)
        Util.throwCustomError(
          422,
          ErrorMessage.CLIENT_ISOLATION_REQUIRED,
          ErrorCode.CLIENT_ISOLATION_REQUIRED
        );
      }

      // if(!wirelessConfiguration?.mobilityDomain){

      //   this.errorWithPrefix(logPrefix,`validateWirelessNetworkConfiguration: user:${identId} Error: mobilityDomain is required`)
      //   Util.throwCustomError(
      //     422,
      //     ErrorMessage.MOBILITY_DOMAIN_REQUIRED,
      //     ErrorCode.MOBILITY_DOMAIN_REQUIRED
      //   );

      // }

      if (!wirelessConfiguration?.ieee80211k) {
        this.errorWithPrefix(logPrefix, `validateWirelessNetworkConfiguration: user:${identId} Error: ieee80211k is required`)
        Util.throwCustomError(
          422,
          ErrorMessage.IEEE8021K_REQUIRED,
          ErrorCode.IEEE8021K_REQUIRED
        );
      }

      if (wirelessConfiguration.hasOwnProperty('hidden') && (wirelessConfiguration.hidden === null || wirelessConfiguration.hidden === undefined)) {
        this.errorWithPrefix(logPrefix, `validateWirelessNetworkConfiguration: user:${identId} Error: hidden is required`)
        Util.throwCustomError(
          422,
          ErrorMessage.HIDDEN_SSID_REQUIRED,
          ErrorCode.HIDDEN_SSID_REQUIRED
        );
      }

      if (!wirelessConfiguration?.clientIdleTimeout) {
        this.errorWithPrefix(logPrefix, `validateWirelessNetworkConfiguration: user:${identId} Error: clientIdleTimeout is required`)
        Util.throwCustomError(
          422,
          ErrorMessage.CLIENT_IDLE_TIMEOUT_REQUIRED,
          ErrorCode.CLIENT_IDLE_TIMEOUT_REQUIRED
        );
      }

      if (wirelessConfiguration?.reKey === null || wirelessConfiguration?.reKey === undefined) {
        this.errorWithPrefix(logPrefix, `validateWirelessNetworkConfiguration: user:${identId} Error: reKey is required`)
        Util.throwCustomError(
          422,
          ErrorMessage.REKEY_MGMT_REQUIRED,
          ErrorCode.REKEY_MGMT_REQUIRED
        );
      }

      if (!wirelessConfiguration?.ieee80211w) {
        this.errorWithPrefix(logPrefix, `validateWirelessNetworkConfiguration: user:${identId} Error: ieee80211w is required`)
        Util.throwCustomError(
          422,
          ErrorMessage.IEEE8021W_REQUIRED,
          ErrorCode.IEEE8021W_REQUIRED
        );
      }

      if (!wirelessConfiguration.hasOwnProperty('stickySteer') || wirelessConfiguration.stickySteer === null || wirelessConfiguration.stickySteer === undefined) {
        this.errorWithPrefix(logPrefix, `validateWirelessNetworkConfiguration: user:${identId} Error: stickySteer is required`)
        Util.throwCustomError(
          422,
          ErrorMessage.STICKY_STEERING_REQUIRED,
          ErrorCode.STICKY_STEERING_REQUIRED
        );
      }

      if (!wirelessConfiguration.hasOwnProperty('roaming') || wirelessConfiguration.roaming === null || wirelessConfiguration.roaming === undefined) {
        this.errorWithPrefix(logPrefix, `validateWirelessNetworkConfiguration: user:${identId} Error: roaming is required`)
        Util.throwCustomError(
          422,
          ErrorMessage.ROAMING_REQUIRED,
          ErrorCode.ROAMING_REQUIRED
        );
      }

      const networkTypeObj = WIRELESS_NETWORK_TYPES_MAPPING[wirelessConfiguration.networkType];
      this.debugWithPrefix(
        logPrefix,
        `networkTypeObj: ${JSON.stringify(networkTypeObj)}`
      );
      if (!networkTypeObj) {
        this.errorWithPrefix(
          logPrefix,
          `validateWirelessNetworkConfiguration: user:${identId} Error: ${ErrorMessage.NETWORKTYPE_NOT_FOUND}`
        );
        Util.throwCustomError(
          422,
          ErrorMessage.NETWORKTYPE_NOT_FOUND,
          ErrorCode.NETWORKTYPE_NOT_FOUND
        );
      }


      const isPassphrase: boolean = wirelessConfiguration.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.PASSPHRASE;

      const isPublic: boolean = wirelessConfiguration.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.PUBLIC;

      const isEnterprise_AAA: boolean = wirelessConfiguration.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.ENTERPRISE_AAA;

      const isMPSK_AAA: boolean = wirelessConfiguration.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.MPSK_AAA;

      const isMPSK_Service: boolean = wirelessConfiguration.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.MPSK_SERVICE;

      const isPasspoint: boolean = wirelessConfiguration.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.PASSPOINT;

      const isMultiPassphrase: boolean = wirelessConfiguration.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.MULTI_PASSPHRASE;


      if (wirelessConfiguration?.clientIsolation && wirelessConfiguration?.isolationAllowedMacs && wirelessConfiguration?.clientIsolation != 'NETWORK' && wirelessConfiguration?.isolationAllowedMacs?.length > 0) {
        this.errorWithPrefix(logPrefix, `validateWirelessNetworkConfiguration: user:${identId} Error: ${ErrorMessage.CLIENT_ISOLATION_FOR_NETWORK}`);
        Util.throwCustomError(
          422,
          ErrorMessage.CLIENT_ISOLATION_FOR_NETWORK,
          ErrorCode.CLIENT_ISOLATION_FOR_NETWORK
        );
      }

      if ((isEnterprise_AAA || isMPSK_AAA || isMPSK_Service || isPasspoint) && wirelessConfiguration?.captive) {
        this.errorWithPrefix(
          logPrefix,
          `validateWirelessNetworkConfiguration: user:${identId} Error: Captive portal is not supported by these network types ${isEnterprise_AAA ? 'Enterprise AAA' : 'MPSK AAA, MPSK Service, Passpoint'}`
        );
        Util.throwCustomError(
          400,
          ErrorMessage.CAPTIVE_NOT_SUPPORTED,
          ErrorCode.CAPTIVE_NOT_SUPPORTED
        );
      }

      if (isEnterprise_AAA) {
        if (!wirelessConfiguration.securityType) {
          this.errorWithPrefix(
            logPrefix,
            `validateWirelessNetworkConfiguration: user:${identId} Error: Security type is required for Enterprise AAA`
          );
          Util.throwCustomError(
            422,
            ErrorMessage.SECURITY_TYPE_REQUIRED,
            ErrorCode.SECURITY_TYPE_REQUIRED
          );
        }
      }

      if (isPassphrase) {
        await this.validatePassPhraseNetworkV2(wirelessConfiguration, identId, logPrefix);
      } else if (isPublic) {
        await this.validateOpenNetworkV2(wirelessConfiguration, identId, logPrefix);
      } else if (isPasspoint) {
        await this.validatePasspointNetworkV2(wirelessConfiguration, identId, logPrefix);
      }


      if (isMPSK_AAA || isEnterprise_AAA || isPasspoint) {

        if (wirelessConfiguration?.password) {
          this.errorWithPrefix(
            logPrefix,
            `validateWirelessNetworkConfiguration: user:${identId} Error: Password is not required for MPSK, Enterprise AAA, and Passpoint`
          );
          Util.throwCustomError(
            422,
            ErrorMessage.PASSWORD_NOT_REQUIRED,
            ErrorCode.PASSWORD_NOT_REQUIRED
          );
        }

        // this validation is already done if passpoint
        if (!isPasspoint) {
          await this.validateExternalServerV2(wirelessConfiguration?.aaa, identId, logPrefix);
        }
      } else {
        if (wirelessConfiguration?.aaa?.roamingKey) {
          this.errorWithPrefix(
            logPrefix,
            `validateWirelessNetworkConfiguration: user:${identId} Error: OKC is supported by these network types 'MPSK AAA', 'Enterprise AAA', and 'Passpoint'`
          );
          Util.throwCustomError(
            422,
            ErrorMessage.OKC_NOT_SUPPORTED,
            ErrorCode.OKC_NOT_SUPPORTED
          );
        }
      }


    } catch (e) {
      this.errorWithPrefix(
        logPrefix,
        `validateWirelessNetworkConfiguration: user:${identId} Error while validating request : `, e
      );
      Util.throwInternalError(e);
    }
  }

  async validatePasspointNetworkV2(wirelessConfiguration: any, identId: any, logPrefix: string = '') {
    try {
      this.infoWithPrefix(logPrefix, `validatePasspointNetworkV2: user:${identId}`);

      // here

      const pp = wirelessConfiguration?.passpoint;

      // 1. Enable check
      if (!pp?.enable) {
        this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Passpoint is not enabled`);
        Util.throwCustomError(400, ErrorMessage.PASSPOINT_REQUIRED, ErrorCode.PASSPOINT_REQUIRED);
      }

      // ========================================
      // MERGE ADVANCED INTO BASE (for validation)
      // ========================================
      const normalizedAdvanced = pp.advanced ? normalizePasspointKeys(pp.advanced) : undefined;
      const mergedConfig = normalizedAdvanced
        ? this.configUtil.applyConfigPatch(identId, pp, normalizedAdvanced)
        : pp;

      // Now validate the MERGED config (not just base)

      // 2. Internet field (REQUIRED)
      if (mergedConfig.internet === undefined || mergedConfig.internet === null) {
        mergedConfig.internet = true; // Default to true
        this.infoWithPrefix(logPrefix, `validatePasspointNetworkV2: internet field not provided, defaulting to true`);
      }

      // 3. Validate friendly-name (REQUIRED, min 1, max 8)
      if (!mergedConfig['friendly-name'] || !Array.isArray(mergedConfig['friendly-name']) || mergedConfig['friendly-name'].length === 0) {
        this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Operator friendly-name is required`);
        Util.throwCustomError(
          422,
          ErrorMessage.PASSPOINT_OPERATOR_NAME_REQUIRED,
          ErrorCode.PASSPOINT_OPERATOR_NAME_REQUIRED
        );
      }
      if (mergedConfig['friendly-name'].length > 8) {
        this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Operator friendly-name exceeds max 8 entries`);
        Util.throwCustomError(
          422,
          ErrorMessage.PASSPOINT_TOO_MANY_FRIENDLY_NAMES,
          ErrorCode.PASSPOINT_TOO_MANY_FRIENDLY_NAMES
        );
      }

      // Validate format and duplicates on MERGED data
      const friendlyNameSet = new Set<string>();
      mergedConfig['friendly-name'].forEach((name: string) => {
        const trimmed = name.trim();

        // 1. Format check — 2 or 3-letter lang code
        if (!/^[a-z]{2,3}:.{1,64}$/i.test(trimmed)) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid Operator friendly-name format: ${name}`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_INVALID_FRIENDLY_NAME,
            ErrorCode.PASSPOINT_INVALID_FRIENDLY_NAME
          );
        }

        // 2. Language code check — must be a real ISO 639-2/3 code
        const langCode = trimmed.split(':')[0].toLowerCase();
        if (!VALID_LANG_CODES.has(langCode)) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid language code in Operator friendly-name: ${langCode}`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_INVALID_LANG_CODE,
            ErrorCode.PASSPOINT_INVALID_LANG_CODE
          );
        }

        // 3. Duplicate check
        if (friendlyNameSet.has(trimmed.toLowerCase())) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Duplicate Operator friendly-name: ${trimmed}`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_DUPLICATE_FRIENDLY_NAME,
            ErrorCode.PASSPOINT_DUPLICATE_FRIENDLY_NAME
          );
        }
        friendlyNameSet.add(trimmed.toLowerCase());
      });

      // 4. Validate domain-name (REQUIRED, min 1, max 16)
      if (!mergedConfig['domain-name'] || !Array.isArray(mergedConfig['domain-name']) || mergedConfig['domain-name'].length === 0) {
        this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: domain-name is required`);
        Util.throwCustomError(
          422,
          ErrorMessage.PASSPOINT_DOMAIN_REQUIRED,
          ErrorCode.PASSPOINT_DOMAIN_REQUIRED
        );
      }
      if (mergedConfig['domain-name'].length > 16) {
        this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: domain-name exceeds max 16 entries`);
        Util.throwCustomError(
          422,
          ErrorMessage.PASSPOINT_TOO_MANY_DOMAINS,
          ErrorCode.PASSPOINT_TOO_MANY_DOMAINS
        );
      }

      // Validate FQDN format on MERGED data
      const FQDN_REGEX = /^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?(\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)+$/i;
      const domainSet = new Set<string>();
      mergedConfig['domain-name'].forEach((domain: string) => {
        const trimmed = domain.trim().toLowerCase();

        if (trimmed.endsWith('.')) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid domain: ${domain}`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_INVALID_DOMAIN,
            ErrorCode.PASSPOINT_INVALID_DOMAIN
          );
        }

        if (!FQDN_REGEX.test(trimmed)) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid domain: ${domain}`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_INVALID_DOMAIN,
            ErrorCode.PASSPOINT_INVALID_DOMAIN
          );
        }

        if (domainSet.has(trimmed)) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Duplicate domain: ${trimmed}`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_DUPLICATE_DOMAIN,
            ErrorCode.PASSPOINT_DUPLICATE_DOMAIN
          );
        }
        domainSet.add(trimmed);
      });

      // 5. Validate roaming-consortium (OPTIONAL, max 16, 6-30 hex chars, even length)
      if (mergedConfig['roaming-consortium']) {
        if (!Array.isArray(mergedConfig['roaming-consortium'])) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: roaming-consortium must be an array`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_INVALID_ROAMING_CONSORTIUM,
            ErrorCode.PASSPOINT_INVALID_ROAMING_CONSORTIUM
          );
        }

        if (mergedConfig['roaming-consortium'].length > 16) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: roaming-consortium exceeds max 16 entries`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_TOO_MANY_ROAMING_CONSORTIUM,
            ErrorCode.PASSPOINT_TOO_MANY_ROAMING_CONSORTIUM
          );
        }

        const oiSet = new Set<string>();
        mergedConfig['roaming-consortium'].forEach((oi: string) => {
          const normalized = oi.trim().toUpperCase().replace(/^0[xX]/, '');

          // Must be hex only, 6-30 chars, even length
          if (!/^[0-9A-F]{6,30}$/.test(normalized) || normalized.length % 2 !== 0) {
            this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid roaming OI: ${oi}`);
            Util.throwCustomError(
              422,
              ErrorMessage.PASSPOINT_INVALID_OI,
              ErrorCode.PASSPOINT_INVALID_OI
            );
          }

          // Check duplicates
          if (oiSet.has(normalized)) {
            this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Duplicate roaming OI: ${normalized}`);
            Util.throwCustomError(
              422,
              ErrorMessage.PASSPOINT_DUPLICATE_OI,
              ErrorCode.PASSPOINT_DUPLICATE_OI
            );
          }
          oiSet.add(normalized);
        });
      }

      // 6. Validate access-network-type (REQUIRED)
      if (mergedConfig['access-network-type'] === undefined || mergedConfig['access-network-type'] === null) {
        this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: access-network-type is required`);
        Util.throwCustomError(
          422,
          ErrorMessage.PASSPOINT_ACCESS_TYPE_REQUIRED,
          ErrorCode.PASSPOINT_ACCESS_TYPE_REQUIRED
        );
      }

      const validAccessTypes = [0, 1, 2, 3, 4, 5, 14, 15];
      if (!validAccessTypes.includes(mergedConfig['access-network-type'])) {
        this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid access-network-type: ${mergedConfig['access-network-type']}`);
        Util.throwCustomError(
          422,
          ErrorMessage.PASSPOINT_INVALID_ACCESS_TYPE,
          ErrorCode.PASSPOINT_INVALID_ACCESS_TYPE
        );
      }

      // 7. Validate venue-group (OPTIONAL, restricted to 0, 1, 2, 6)
      if (mergedConfig['venue-group'] !== undefined) {
        const validVenueGroups = [0, 1, 2, 6];
        if (!validVenueGroups.includes(mergedConfig['venue-group'])) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid venue-group: ${mergedConfig['venue-group']}`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_INVALID_VENUE_GROUP,
            ErrorCode.PASSPOINT_INVALID_VENUE_GROUP
          );
        }
      }

      // 8. Validate venue-type (OPTIONAL, 0-8 range)
      if (mergedConfig['venue-type'] !== undefined) {
        if (mergedConfig['venue-type'] < 0 || mergedConfig['venue-type'] > 8) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid venue-type: ${mergedConfig['venue-type']}`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_INVALID_VENUE_TYPE,
            ErrorCode.PASSPOINT_INVALID_VENUE_TYPE
          );
        }
      }

      // 9. Validate anqp-3gpp-cell-net format (OPTIONAL, max 32)
      if (mergedConfig['anqp-3gpp-cell-net'] && Array.isArray(mergedConfig['anqp-3gpp-cell-net'])) {
        if (mergedConfig['anqp-3gpp-cell-net'].length > 32) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: anqp-3gpp-cell-net exceeds max 32 entries`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_TOO_MANY_3GPP,
            ErrorCode.PASSPOINT_TOO_MANY_3GPP
          );
        }

        const mccMncSet = new Set<string>();
        mergedConfig['anqp-3gpp-cell-net'].forEach((mccmnc: string) => {
          const trimmed = mccmnc.trim();

          if (!/^\d{3},\d{2,3}$/.test(trimmed)) {
            this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid 3GPP format: ${mccmnc}`);
            Util.throwCustomError(
              422,
              ErrorMessage.PASSPOINT_INVALID_3GPP_FORMAT,
              ErrorCode.PASSPOINT_INVALID_3GPP_FORMAT
            );
          }

          // Check duplicates
          if (mccMncSet.has(trimmed)) {
            this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Duplicate 3GPP entry: ${trimmed}`);
            Util.throwCustomError(
              422,
              ErrorMessage.PASSPOINT_DUPLICATE_3GPP,
              ErrorCode.PASSPOINT_DUPLICATE_3GPP
            );
          }
          mccMncSet.add(trimmed);
        });
      }

      // 10. Validate NAI Realm (REQUIRED, max 16, max 512 chars each)
      if (!mergedConfig['nai-realm'] || !Array.isArray(mergedConfig['nai-realm']) || mergedConfig['nai-realm'].length === 0) {
        this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: nai-realm is required`);
        Util.throwCustomError(
          422,
          ErrorMessage.PASSPOINT_NAI_REALM_REQUIRED,
          ErrorCode.PASSPOINT_NAI_REALM_REQUIRED
        );
      }

      if (mergedConfig['nai-realm'].length > 16) {
        this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: nai-realm exceeds max 16 entries`);
        Util.throwCustomError(
          422,
          ErrorMessage.PASSPOINT_TOO_MANY_NAI_REALMS,
          ErrorCode.PASSPOINT_TOO_MANY_NAI_REALMS
        );
      }

      const naiRealmSet = new Set<string>();

      mergedConfig['nai-realm'].forEach((realm: string) => {
        // 1. Newline / empty / length check on RAW string (before any trim)
        // Must be on raw to catch embedded newlines like "0,example.org\n"
        if (!realm || /[\n\r]/.test(realm) || realm.length > 512) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: NAI realm invalid (empty, newlines, or >512 chars): ${realm}`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_INVALID_NAI_REALM,
            ErrorCode.PASSPOINT_INVALID_NAI_REALM
          );
        }

        // 2. Format split: <encoding>,<realm>[,<EAP methods>...]
        // Must have at least 2 comma-separated parts
        const parts = realm.split(',');
        if (parts.length < 2) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: NAI realm missing comma separator: ${realm}`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_INVALID_NAI_REALM,
            ErrorCode.PASSPOINT_INVALID_NAI_REALM
          );
        }

        const encodingPart = parts[0];
        const realmPart = parts[1];

        // 3. Encoding check — no trimming, spaces in encoding are invalid
        // Valid values: 0 (RFC 4282), 1 (UTF-8), utf8, UTF8, utf-8, UTF-8
        if (!/^(0|1|utf-?8)$/i.test(encodingPart)) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid encoding (must be 0, 1, or utf-8): "${encodingPart}"`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_INVALID_NAI_REALM,
            ErrorCode.PASSPOINT_INVALID_NAI_REALM
          );
        }

        // 4. Light realm validation - just check for realm-like token with a dot
        // Per documentation: treat as raw hostapd payload strings with optional light validation
        // Allows EAP method specifications like "0,example.org,13[5:6],21[2:4][5:7]"
        if (!/\./.test(realmPart)) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: NAI realm must contain a domain with at least one dot: ${realm}`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_INVALID_NAI_REALM,
            ErrorCode.PASSPOINT_INVALID_NAI_REALM
          );
        }

        // 5. Duplicate check (case-insensitive)
        const normalized = realm.toLowerCase();
        if (naiRealmSet.has(normalized)) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Duplicate nai-realm entry: ${realm}`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_DUPLICATE_NAI_REALM,
            ErrorCode.PASSPOINT_DUPLICATE_NAI_REALM
          );
        }

        naiRealmSet.add(normalized);
      });

      // 11. Validate venue-name format (OPTIONAL)
      if (mergedConfig['venue-name'] && Array.isArray(mergedConfig['venue-name'])) {
        mergedConfig['venue-name'].forEach((vn: string) => {
          if (!/^[a-z]{3}:.+$/.test(vn) || vn.length > 260) {
            this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid venue-name: ${vn}`);
            Util.throwCustomError(
              422,
              ErrorMessage.PASSPOINT_INVALID_VENUE_NAME,
              ErrorCode.PASSPOINT_INVALID_VENUE_NAME
            );
          }
        });
      }

      // 12. Validate hessid (OPTIONAL, MAC address format)
      if (mergedConfig.hessid && !/^([0-9a-fA-F]{2}:){5}[0-9a-fA-F]{2}$/.test(mergedConfig.hessid)) {
        this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid hessid: ${mergedConfig.hessid}`);
        Util.throwCustomError(
          422,
          ErrorMessage.PASSPOINT_INVALID_HESSID,
          ErrorCode.PASSPOINT_INVALID_HESSID
        );
      }

      // 13. Validate connection-capability (OPTIONAL)
      if (mergedConfig['connection-capability'] && Array.isArray(mergedConfig['connection-capability'])) {
        mergedConfig['connection-capability'].forEach((cap: string) => {
          // Format: proto:port:status where proto=1/6/17, port=0-65535, status=0/1/2
          if (!/^(1|6|17):(\d{1,5}):[012]$/.test(cap)) {
            this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid connection-capability: ${cap}`);
            Util.throwCustomError(
              422,
              ErrorMessage.PASSPOINT_INVALID_CONN_CAP,
              ErrorCode.PASSPOINT_INVALID_CONN_CAP
            );
          }

          // Validate port range
          const parts = cap.split(':');
          const port = parseInt(parts[1]);
          if (port > 65535) {
            Util.throwCustomError(
              422,
              ErrorMessage.PASSPOINT_INVALID_CONN_CAP,
              ErrorCode.PASSPOINT_INVALID_CONN_CAP
            );
          }
        });
      }

      // 14. Validate ipaddr-type-available (OPTIONAL, 0-255)
      if (mergedConfig['ipaddr-type-available'] !== undefined) {
        if (mergedConfig['ipaddr-type-available'] < 0 || mergedConfig['ipaddr-type-available'] > 255) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid ipaddr-type-available: ${mergedConfig['ipaddr-type-available']}`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_INVALID_IP_TYPE,
            ErrorCode.PASSPOINT_INVALID_IP_TYPE
          );
        }
      }

      // 15. Validate operating-class (OPTIONAL, hex string)
      if (mergedConfig['operating-class']) {
        if (!/^[0-9a-fA-F]+$/.test(mergedConfig['operating-class'])) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid operating-class: ${mergedConfig['operating-class']}`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_INVALID_OPERATING_CLASS,
            ErrorCode.PASSPOINT_INVALID_OPERATING_CLASS
          );
        }
      }

      // 16. Validate bss-load format (OPTIONAL)
      if (mergedConfig['bss-load']) {
        if (!/^\d+:\d+:\d+$/.test(mergedConfig['bss-load'])) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid bss-load format: ${mergedConfig['bss-load']}`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_INVALID_BSS_LOAD,
            ErrorCode.PASSPOINT_INVALID_BSS_LOAD
          );
        }
      }

      // 17. Validate gas-address3 (OPTIONAL, 0/1/2)
      if (mergedConfig['gas-address3'] !== undefined) {
        if (![0, 1, 2].includes(mergedConfig['gas-address3'])) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid gas-address3: ${mergedConfig['gas-address3']}`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_INVALID_GAS_ADDRESS3,
            ErrorCode.PASSPOINT_INVALID_GAS_ADDRESS3
          );
        }
      }

      // 18. Validate wan-metrics structure (OPTIONAL)
      if (mergedConfig['wan-metrics']) {
        const wm = mergedConfig['wan-metrics'];

        // If wan-metrics is still a string (from base config, not advanced), parse it
        const wmObj = typeof wm === 'string' ? parseWanMetricsString(wm) : wm;
        if (!wmObj || typeof wmObj !== 'object') {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: wan-metrics must be a valid object or hostapd-format string`);
          Util.throwCustomError(422, ErrorMessage.PASSPOINT_INVALID_WAN_METRICS, ErrorCode.PASSPOINT_INVALID_WAN_METRICS);
        }

        // Replace the string with the parsed object for downstream use
        mergedConfig['wan-metrics'] = wmObj;

        // Validate link-status (required)
        if (!wmObj['link-status'] || !['up', 'down', 'testing'].includes(wmObj['link-status'])) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid wan-metrics link-status: ${wmObj['link-status']}`);
          Util.throwCustomError(422, ErrorMessage.PASSPOINT_INVALID_WAN_METRICS, ErrorCode.PASSPOINT_INVALID_WAN_METRICS);
        }

        // Validate downlink speed (0..4294967295 kbps)
        if (wmObj.downlink !== undefined) {
          const dl = Number(wmObj.downlink);
          if (!Number.isInteger(dl) || dl < 0 || dl > 4294967295) {
            this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid wan-metrics downlink speed: ${wmObj.downlink}`);
            Util.throwCustomError(422, ErrorMessage.PASSPOINT_INVALID_WAN_METRICS, ErrorCode.PASSPOINT_INVALID_WAN_METRICS);
          }
        }

        // Validate uplink speed (0..4294967295 kbps)
        if (wmObj.uplink !== undefined) {
          const ul = Number(wmObj.uplink);
          if (!Number.isInteger(ul) || ul < 0 || ul > 4294967295) {
            this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid wan-metrics uplink speed: ${wmObj.uplink}`);
            Util.throwCustomError(422, ErrorMessage.PASSPOINT_INVALID_WAN_METRICS, ErrorCode.PASSPOINT_INVALID_WAN_METRICS);
          }
        }

        // Validate downlink-load (0..255)
        if (wmObj['downlink-load'] !== undefined) {
          const dlLoad = Number(wmObj['downlink-load']);
          if (!Number.isInteger(dlLoad) || dlLoad < 0 || dlLoad > 255) {
            this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid wan-metrics downlink-load: ${wmObj['downlink-load']}`);
            Util.throwCustomError(422, ErrorMessage.PASSPOINT_INVALID_WAN_METRICS, ErrorCode.PASSPOINT_INVALID_WAN_METRICS);
          }
        }

        // Validate uplink-load (0..255)
        if (wmObj['uplink-load'] !== undefined) {
          const ulLoad = Number(wmObj['uplink-load']);
          if (!Number.isInteger(ulLoad) || ulLoad < 0 || ulLoad > 255) {
            this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid wan-metrics uplink-load: ${wmObj['uplink-load']}`);
            Util.throwCustomError(422, ErrorMessage.PASSPOINT_INVALID_WAN_METRICS, ErrorCode.PASSPOINT_INVALID_WAN_METRICS);
          }
        }

        // Validate lmd - load measurement duration (0..65535, tenths of second)
        if (wmObj.lmd !== undefined) {
          const lmd = Number(wmObj.lmd);
          if (!Number.isInteger(lmd) || lmd < 0 || lmd > 65535) {
            this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid wan-metrics lmd: ${wmObj.lmd}`);
            Util.throwCustomError(422, ErrorMessage.PASSPOINT_INVALID_WAN_METRICS, ErrorCode.PASSPOINT_INVALID_WAN_METRICS);
          }
        }
      }

      // 19. Validate Advanced Passpoint JSON (OPTIONAL, max 16KB, must be valid JSON object)
      if (pp.advanced) {
        // Must be a plain object, not array or string
        if (typeof pp.advanced !== 'object' || Array.isArray(pp.advanced) || pp.advanced === null) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: advanced must be a JSON object`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_INVALID_ADVANCED_JSON,
            ErrorCode.PASSPOINT_INVALID_ADVANCED_JSON
          );
        }

        // Max 16KB
        if (JSON.stringify(pp.advanced).length > 16384) {
          this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: advanced JSON exceeds 16KB`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPOINT_ADVANCED_TOO_LARGE,
            ErrorCode.PASSPOINT_ADVANCED_TOO_LARGE
          );
        }
      }

      // 20. Validate AAA (REQUIRED for Passpoint)
      if (!wirelessConfiguration.aaa?.radius && !wirelessConfiguration.aaa?.radSec) {
        this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: AAA RADIUS configuration is required for Passpoint`);
        Util.throwCustomError(
          422,
          ErrorMessage.PASSPOINT_AAA_REQUIRED,
          ErrorCode.PASSPOINT_AAA_REQUIRED
        );
      }

      await this.validateExternalServerV2(wirelessConfiguration.aaa, identId, logPrefix);

      // 21. Validate security type (REQUIRED)
      if (!wirelessConfiguration.securityType) {
        this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Security type is required for Passpoint`);
        Util.throwCustomError(
          422,
          ErrorMessage.SECURITY_TYPE_REQUIRED,
          ErrorCode.SECURITY_TYPE_REQUIRED
        );
      }

      // Passpoint requires Enterprise (802.1X) security
      const validSecurityTypes = ['WPA2', 'WPA3', 'WPA3-Transition'];
      if (!validSecurityTypes.includes(wirelessConfiguration.securityType)) {
        this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Invalid security type '${wirelessConfiguration.securityType}' for Passpoint`);
        Util.throwCustomError(
          422,
          ErrorMessage.PASSPOINT_INVALID_SECURITY_TYPE,
          ErrorCode.PASSPOINT_INVALID_SECURITY_TYPE
        );
      }

      this.infoWithPrefix(logPrefix, `validatePasspointNetworkV2: user:${identId} - All Passpoint validations passed`);

    } catch (e) {
      this.errorWithPrefix(logPrefix, `validatePasspointNetworkV2: Error:`, e);
      Util.throwInternalError(e);
    }
  }

  async syncMultiPassphraseNetwork(
    identityName: string,
    updatedAt: string,
    identityId: string,
    networkId: number,
    incomingEntries: MultiPassphraseEntry[],
    ssid: string,
    authToken: string,
  ): Promise<MultiPassphraseEntry[]> {

    const dbName = `network_${networkId}`;

    try {
      const network = await this.networkRepository.findOne({where: {networkId: networkId, isActive: true}});
      this.info(`Current network configuration for network ${networkId}: ${JSON.stringify(network?.configuration)}`);

      const existingEntries =
        ((network?.configuration as any)?.wireless?.passphrases ?? []) as MultiPassphraseEntry[];

      const existingMap = new Map(existingEntries.map(p => [p.passphraseId, p]));
      const incomingMap = new Map(incomingEntries.map(p => [p.passphraseId, p]));

      const toDelete: MultiPassphraseEntry[] = [];

      const toAdd: MultiPassphraseEntry[] = [];

      const toUpdate: MultiPassphraseEntry[] = [];

      for (const incoming of incomingEntries) {
        const existing = existingMap.get(incoming.passphraseId);

        if (!existing) {
          toAdd.push(incoming);
          continue;
        }

        if (existing.password !== incoming.password) {
          toDelete.push(existing);
          toAdd.push(incoming);
          continue;
        }

        const needsUpdate =
          existing.vlanId !== incoming.vlanId ||
          existing.expiresOn !== incoming.expiresOn ||
          existing.upRateKbps !== incoming.upRateKbps ||
          existing.downRateKbps !== incoming.downRateKbps;

        if (needsUpdate) {
          toUpdate.push(incoming);
        }
      }

      for (const existing of existingEntries) {
        if (!incomingMap.has(existing.passphraseId)) {
          toDelete.push(existing);
        }
      }
      this.info(`Multi-passphrase sync for network ${networkId} - To Add: ${toAdd.length}, To Update: ${toUpdate.length}, To Delete: ${toDelete.length}`);

      if (toUpdate.length > 0) {
        const res = await this.mpskApi.updatePassphrases({
          db_name: dbName,
          entry_list: toUpdate.map(p => ({
            vlan_id: p.vlanId,
            psk: p.password,
            expires_at: p.expiresOn ?? null,
            ratelimit_tx: p.upRateKbps ?? null,
            ratelimit_rx: p.downRateKbps ?? null,
            psk_id: p.passphraseId,
          })),
        });
        this.info(`Updated ${toUpdate.length} passphrases in MPSK for network ${networkId}, MPSK response: ${JSON.stringify(res)}`);
      }

      if (toDelete.length > 0) {
        const res = await this.mpskApi.deletePassphrases({
          db_name: dbName,
          entry_list: toDelete.map(p => p.password),
        });
        this.info(`Deleted ${toDelete.length} passphrases in MPSK for network ${networkId}, MPSK response: ${JSON.stringify(res)}`);
        await this.disconnectClientForMultiPassphrase(networkId, identityId, null,toDelete.map(p => Number(p.passphraseId)));
      }

      let successfulAdds: MultiPassphraseEntry[] = [];
      let failedSet = new Set<string>();

      if (toAdd.length > 0) {
        const addResult: MpskResult =
          await this.handleMultiPassphrase(
            updatedAt,
            identityName,
            networkId,
            toAdd,
            authToken,
            ssid
          );

        failedSet = new Set<string>(addResult.failedEntries);

        successfulAdds = toAdd.filter(
          p => !failedSet.has(p.password)
        );

        if (failedSet.size > 0) {
          this.warn(
            `Removing failed passphrases: ${[...failedSet].join(", ")}`
          );
        }
      }

      const finalEntries = incomingEntries.filter(
        p => !failedSet.has(p.password)
      );
      this.info(`Final passphrase list for network ${networkId} after MPSK sync: ${finalEntries.map(e => e.password).join(", ")}`);

      if (finalEntries.length === 0) {
        Util.throwCustomError(
          422,
          ErrorMessage.ALL_PASSPHRASES_FAILED,
          ErrorCode.ALL_PASSPHRASES_FAILED
        );
      }
      this.info(`Multi-passphrase sync completed for network ${networkId}. Total successful entries: ${finalEntries.length}`);
      return finalEntries;

    } catch (err) {
      this.error(`Multi-passphrase sync failed for network ${networkId}`, err);
      throw err;
    }
  }

  async handleMultiPassphrase(
      createdAt: string,
      identityName: string,
      networkId: number,
      entries: MultiPassphraseEntry[],
      authToken: string,
      ssid: string,
    ): Promise<MpskResult> {
      if (!entries || entries.length === 0) {
        return {
          success: false,
          failedCount: 0,
          successfulEntries: [],
          failedEntries: [],
        };
      }

      const dbName = `network_${networkId}`;

      const entryList = entries.map((e) => ({
        psk: e.password,
        vlan_id: e.vlanId,
        expires: e.expiresOn,
        ratelimit_tx: e.upRateKbps,
        ratelimit_rx: e.downRateKbps,
        psk_id: e.passphraseId,
        enabled: true,
        user_id:identityName,
        created: createdAt,
      }));

      try {
        const mpskPayload = {
          db_name: dbName,
          auth_token: authToken,
          ssids: [ssid],
          entry_list: entryList,
        };

        this.info(
          `Sending ${entryList.length} passphrases to MPSK for network ${networkId}`,
        );

        const res = await this.mpskApi.addPassphrases(mpskPayload);
        this.info(`MPSK response for network ${networkId}: ${JSON.stringify(res)}`);

        if (res.success) {
          this.info(`All passphrases successfully added to MPSK for network ${networkId}`);
          return {
            success: true,
            failedCount: 0,
            successfulEntries: entries,
            failedEntries: [],
          };
        }

        const failedList = res.failed_entry_list || [];
        this.info(`Failed passphrases for network ${networkId}: ${JSON.stringify(failedList)}`);

        const failedSet = new Set(
          failedList.map((f: any) => f.entry),
        );

        const successfulEntries = entries.filter(
          (e) => !failedSet.has(e.password),
        );
        this.info(`Successful passphrases for network ${networkId}: ${successfulEntries.map(e => e.password).join(", ")}`);

        return {
          success: false,
          failedCount: failedSet.size,
          successfulEntries,
          failedEntries: [...failedSet] as string[],
        };

      } catch (err) {
        this.error(`MPSK failed for network ${networkId}`, err);
        throw err;
      }
  }

  private vlanValidation(vlan: number, vlanRanges: Array<{ start: number; end: number }>): boolean {
        try {
            // Check if VLAN falls within any of the provided ranges
            for (const range of vlanRanges) {

                // Check if VLAN is within this range (inclusive)
                if (vlan >= range?.start && vlan <= range?.end) {
                    return true;
                }
            }

            // VLAN doesn't fall within any range
            const rangeStrings = vlanRanges.map(r => `[${r.start}-${r.end}]`).join(', ');
            this.info(`VLAN ${vlan} is invalid - not within allowed ranges: ${rangeStrings}`);
            return false;

        } catch (error: any) {
            this.error(`vlanValidation: Error: ${error.message}`);
            throw error;
        }
  }

  async validateMultiPassphraseNetwork(network: any, identId: any, logPrefix: string = '') {
    try {
      this.infoWithPrefix(logPrefix, `validateMultiPassphraseNetwork: user:${identId} network: ${JSON.stringify(network)}`);

      const idSet = new Set<number>();

      const entriers = network.configuration.wireless.passphrases as MultiPassphraseEntry[];
      for (const entry of entriers) {
        const id = entry.passphraseId;

        if (id === undefined || id === null) {
          throw new Error("passphraseId is required for all entries");
        }

        if (!Number.isInteger(id)) {
          throw new Error(`passphraseId must be an integer. Received: ${id}`);
        }

        if (id < 1 || id > 5) {
          throw new Error(`passphraseId must be between 1 and 5. Received: ${id}`);
        }

        if (idSet.has(id)) {
          throw new Error(`Duplicate passphraseId detected: ${id}`);
        }

        idSet.add(id);
      }
      const vlanRanges = network?.configuration?.general?.dynamicVlan;
      if (!Array.isArray(vlanRanges) || vlanRanges.length === 0) {
        Util.throwCustomError(
          400,
          ErrorMessage.VLAN_RANGES_REQUIRED,
          ErrorCode.VLAN_RANGES_REQUIRED
        );
      }

      // Check if passphrases array exists
      if (!network?.configuration?.wireless?.passphrases) {
        this.errorWithPrefix(logPrefix, `validateMultiPassphraseNetwork: user:${identId} Error: passphrases is required for MULTI_PASSPHRASE network type`);
        Util.throwCustomError(
          422,
          ErrorMessage.PASS_PHRASES_REQUIRED,
          ErrorCode.PASS_PHRASES_REQUIRED
        );
      }

      // Check if it's an array
      if (!Array.isArray(network?.configuration?.wireless?.passphrases)) {
        this.errorWithPrefix(logPrefix, `validateMultiPassphraseNetwork: user:${identId} Error: passphrases must be an array`);
        Util.throwCustomError(
          422,
          ErrorMessage.PASS_PHRASES_INVALID_FORMAT,
          ErrorCode.PASS_PHRASES_INVALID_FORMAT
        );
      }

      // Check max 5 passphrases
      if (network?.configuration?.wireless?.passphrases.length > 5) {
        this.errorWithPrefix(logPrefix, `validateMultiPassphraseNetwork: user:${identId} Error: Maximum 5 passphrases allowed, got ${network?.configuration?.wireless?.passphrases.length}`);
        Util.throwCustomError(
          422,
          ErrorMessage.TOO_MANY_PASS_PHRASES,
          ErrorCode.TOO_MANY_PASS_PHRASES
        );
      }

      // Check minimum 1 passphrase
      if (network?.configuration?.wireless?.passphrases.length < 1) {
        this.errorWithPrefix(logPrefix, `validateMultiPassphraseNetwork: user:${identId} Error: At least 1 passphrase is required`);
        Util.throwCustomError(
          422,
          ErrorMessage.MINIMUM_PASS_PHRASES_REQUIRED,
          ErrorCode.MINIMUM_PASS_PHRASES_REQUIRED
        );
      }

      // Validate each passphrase
      const passwordSet = new Set<string>();

      for (let i = 0; i < network?.configuration?.wireless?.passphrases.length; i++) {
        const passphrase = network?.configuration?.wireless?.passphrases[i];

        // Check required fields
        if (!passphrase.password) {
          this.errorWithPrefix(logPrefix, `validateMultiPassphraseNetwork: user:${identId} Error: password is required for passphrase ${i + 1}`);
          Util.throwCustomError(
            422,
            ErrorMessage.PASSPHRASE_PASSWORD_REQUIRED,
            ErrorCode.PASSPHRASE_PASSWORD_REQUIRED
          );
        }

        if (passphrase.vlanId === undefined || passphrase.vlanId === null) {
          this.errorWithPrefix(logPrefix, `validateMultiPassphraseNetwork: user:${identId} Error: vlanId is required for passphrase ${i + 1}`);
          Util.throwCustomError(
            422,
            ErrorMessage.VLAN_ID_REQUIRED,
            ErrorCode.VLAN_ID_REQUIRED
          );
        }

        // Validate password length (assuming 8-63 chars like WPA2)
        if (passphrase.password.length < 8 || passphrase.password.length > 63) {
          this.errorWithPrefix(logPrefix, `validateMultiPassphraseNetwork: user:${identId} Error: password must be 8-63 characters for passphrase ${i + 1}`);
          Util.throwCustomError(
            422,
            ErrorMessage.INVALID_PASSWORD_LENGTH,
            ErrorCode.INVALID_PASSWORD_LENGTH
          );
        }

        if (!this.vlanValidation(passphrase.vlanId, vlanRanges)) {
          this.errorWithPrefix(logPrefix, `validateMultiPassphraseNetwork: user:${identId} Error: vlanId must be between range for passphrase ${i + 1}`);
          Util.throwCustomError(
            422,
            ErrorMessage.INVALID_VLAN_ID,
            ErrorCode.INVALID_VLAN_ID
          );
        }

        // Check for duplicate passwords
        if (passwordSet.has(passphrase.password)) {
          this.errorWithPrefix(logPrefix, `validateMultiPassphraseNetwork: user:${identId} Error: duplicate password found for passphrase ${i + 1}`);
          Util.throwCustomError(
            422,
            ErrorMessage.DUPLICATE_PASSWORD,
            ErrorCode.DUPLICATE_PASSWORD
          );
        }
        passwordSet.add(passphrase.password);

        // Validate expiresOn if provided (should be ISO date string or null)
        if (passphrase.expiresOn !== null && passphrase.expiresOn !== undefined) {
          const expiresDate = new Date(passphrase.expiresOn);
          if (isNaN(expiresDate.getTime())) {
            this.errorWithPrefix(logPrefix, `validateMultiPassphraseNetwork: user:${identId} Error: expiresOn must be a valid ISO date string for passphrase ${i + 1}`);
            Util.throwCustomError(
              422,
              ErrorMessage.INVALID_EXPIRES_ON,
              ErrorCode.INVALID_EXPIRES_ON
            );
          }
        }

        // Validate upRateKbps and downRateKbps (should be numbers >= 0)
        if (passphrase.upRateKbps !== null && passphrase.upRateKbps !== undefined && passphrase.upRateKbps < 0) {
          this.errorWithPrefix(logPrefix, `validateMultiPassphraseNetwork: user:${identId} Error: upRateKbps must be >= 0 for passphrase ${i + 1}`);
          Util.throwCustomError(
            422,
            ErrorMessage.INVALID_UP_RATE,
            ErrorCode.INVALID_UP_RATE
          );
        }

        if (passphrase.downRateKbps !== null && passphrase.downRateKbps !== undefined && passphrase.downRateKbps < 0) {
          this.errorWithPrefix(logPrefix, `validateMultiPassphraseNetwork: user:${identId} Error: downRateKbps must be >= 0 for passphrase ${i + 1}`);
          Util.throwCustomError(
            422,
            ErrorMessage.INVALID_DOWN_RATE,
            ErrorCode.INVALID_DOWN_RATE
          );
        }
      }

      this.infoWithPrefix(logPrefix, `validateMultiPassphraseNetwork: user:${identId} - All MULTI_PASSPHRASE validations passed`);

    } catch (e) {
      this.errorWithPrefix(logPrefix, `validateMultiPassphraseNetwork: Error:`, e);
      Util.throwInternalError(e);
    }
  }

  async disconnectClientForMultiPassphrase(
    networkId: number,
    identityId: string,
    panId?: number | null,
    passphraseId?: number[] | null,
    email?: string,
    userName?: string,
  ): Promise<void> {
    try {
      const infraQuery = `
      SELECT
        infra.org_id as "orgId",
        infra.venue_id as "venueId",
        infra.mac_address as "macAddress",
        infra.infra_item_id as "infraItemId",
        venue.site_id as "siteId"
      FROM "AttachedNetwork" an
      INNER JOIN "Venue" venue ON venue.venue_id = an.venueid AND venue.is_active = true
      INNER JOIN "Infrastructure" infra ON infra.venue_id = venue.venue_id
        AND infra.is_active = true AND infra.real_infra = true AND infra.infra_category = 1
      WHERE an.networkid = $1

      UNION

      SELECT
        infra.org_id as "orgId",
        infra.venue_id as "venueId",
        infra.mac_address as "macAddress",
        infraNetwork.infra_item_id as "infraItemId",
        venue.site_id as "siteId"
      FROM "InfraNetwork" infraNetwork
      INNER JOIN "Infrastructure" infra ON infra.infra_item_id = infraNetwork.infra_item_id
        AND infra.is_active = true AND infra.real_infra = true AND infra.infra_category = 1
      INNER JOIN "Venue" venue ON venue.venue_id = infra.venue_id AND venue.is_active = true
      WHERE infraNetwork.network_id = $1
      `;

      const infras = await this.infrastructureRepository.execute(infraQuery, [networkId]);

      if (!infras || infras.length === 0) {
        this.info(`disconnectClientForMultiPassphrase: No active infrastructures found for network ${networkId}`);
        return;
      }

      await this.clientDisconnectFromInfras(infras as any[],identityId, networkId, null,panId, passphraseId, email, userName);
      this.info(`disconnectClientForMultiPassphrase: Disconnection commands executed for network ${networkId} with passphraseId: ${passphraseId}`);
    } catch (error: any) {
      this.error(`disconnectClientForMultiPassphrase: Error: ${error.message}`);
      throw error;
    }
  }


  async clientDisconnectFromInfras(
    infras: {orgId: number; venueId: number, macAddress: string; siteId: number; infraItemId: number; [key: string]: any }[],
    identityId: string,
    networkId?: number | null,
    clientMac?: string | null,
    panId?: number | null,
    passphraseId?: number[] | null,
    email?: string,
    userName?: string,
  ): Promise<void> {
    try {
      if (!this.CGW_ENABLED) {
        this.error(`clientDisconnectFromInfras: CGW is disabled. Cannot execute client disconnect commands for infras: ${infras.map(i => i.infraItemId).join(', ')}`);
        Util.throwInternalError({ message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.DISABLED });
      }

      const now = new Date().toISOString()
      const dbName = `network_${networkId}`;

      await PromisePool
        .for(infras)
        .withConcurrency(Math.min(infras.length, 10))
        .process(async infra => {
          const payload: any = {
          orgId: infra.orgId,
          venueId: infra.venueId,
          macAddress: infra.macAddress,
          command: 'rrm',
          data: {
            serial: infra.macAddress.match(/.{2}/g)?.join(':'),
            actions: [
              {
                action: "kick",
                force_deauth: true,
                ...(clientMac != null && { addr: clientMac }),
                ...(panId != null && { pan_ids: [panId] }),
                ...(passphraseId != null && { psk_ids: passphraseId }),
                db_name: dbName,
              }
            ]
          },
          siteId: infra.siteId,
          infraItemId: infra.infraItemId,
          identityId: identityId,
          email,
          userName,
          createdAt: now,
          executedAt: now
        };

        let options = {
          ignoreFirstSuccessResponse: true
        }

        await this.entityHandler.executeTrigger(payload, options);
      });
      this.info(`clientDisconnectFromInfras: Disconnection commands executed for infras: ${infras.map(i => i.infraItemId).join(', ')} for clientMac: ${clientMac} passphraseId: ${passphraseId}`);
    } catch (error: any) {
      this.error(`clientDisconnectFromInfras: Error: ${error.message}`);
      throw error;
    }
  }

  /**
 * Deep merge helper: merges source into target
 * - Objects: deep merge recursively
 * - Arrays: replace (source overwrites target)
 * - Primitives: replace
 */
  // private deepMerge(target: any, source: any): any {
  //   // 1. Arrays: always replace
  //   if (Array.isArray(source)) {
  //     return source;
  //   }

  //   // 2. Non-objects/null/undefined: return source as-is
  //   if (!source || typeof source !== 'object') {
  //     return source;
  //   }

  //   // 3. Ensure target is a valid object for merging
  //   const baseTarget = (target && typeof target === 'object' && !Array.isArray(target))
  //     ? target
  //     : {};

  //   // 4. Shallow copy target once
  //   const output = {...baseTarget};

  //   // 5. Iterate source keys using for...of (faster than forEach)
  //   const keys = Object.keys(source);
  //   for (let i = 0; i < keys.length; i++) {
  //     const key = keys[i];
  //     const sourceValue = source[key];
  //     const targetValue = baseTarget[key];

  //     if (Array.isArray(sourceValue)) {
  //       // Arrays: replace entirely
  //       output[key] = sourceValue;
  //     } else if (sourceValue && typeof sourceValue === 'object') {
  //       // Objects: recurse for deep merge
  //       output[key] = this.deepMerge(targetValue, sourceValue);
  //     } else {
  //       // Primitives (string, number, boolean, null, undefined): replace
  //       output[key] = sourceValue;
  //     }
  //   }

  //   return output;
  // }

  /**
   * Validates that taggedVlan ranges don't contain the untaggedVlan
   * and checks for overlapping ranges
   */
  async validateTaggedUntaggedVlans(network: any, identId: any, logPrefix: string = '') {
    try {
      this.infoWithPrefix(logPrefix, `validateTaggedUntaggedVlans:user:${identId}`);

      const taggedVlan = network?.configuration?.general?.taggedVlan || [];
      const untaggedVlan = network?.configuration?.general?.untaggedVlan;

      if (!taggedVlan.length || untaggedVlan === undefined || untaggedVlan === null) {
        return; // Nothing to validate
      }

      // Expand tagged VLAN ranges into individual VLAN IDs
      const vlanSet = new Set<number>();
      const ranges: Array<{start: number, end: number}> = [];

      for (const range of taggedVlan) {
        if (range && typeof range === 'object' && range.start != null && range.end != null) {
          const start = Number(range.start);
          const end = Number(range.end);

          // Validate range values
          if (!Number.isInteger(start) || !Number.isInteger(end)) {
            this.errorWithPrefix(logPrefix, `validateTaggedUntaggedVlans:user:${identId} Error: Invalid VLAN range values`);
            Util.throwCustomError(
              422,
              ErrorMessage.INVALID_VLAN_CONFIGURATION,
              ErrorCode.INVALID_VLAN_CONFIGURATION
            );
          }

          if (start < 1 || start > 4096 || end < 1 || end > 4096) {
            this.errorWithPrefix(logPrefix, `validateTaggedUntaggedVlans:user:${identId} Error: VLAN range out of bounds`);
            Util.throwCustomError(
              422,
              ErrorMessage.INVALID_VLAN_CONFIGURATION,
              ErrorCode.INVALID_VLAN_CONFIGURATION
            );
          }

          if (start > end) {
            this.errorWithPrefix(logPrefix, `validateTaggedUntaggedVlans:user:${identId} Error: VLAN range start > end`);
            Util.throwCustomError(
              422,
              ErrorMessage.INVALID_VLAN_CONFIGURATION,
              ErrorCode.INVALID_VLAN_CONFIGURATION
            );
          }

          // Check for overlapping ranges
          for (const existingRange of ranges) {
            if ((start <= existingRange.end && end >= existingRange.start)) {
              this.errorWithPrefix(logPrefix, `validateTaggedUntaggedVlans:user:${identId} Error: Overlapping VLAN ranges detected`);
              Util.throwCustomError(
                422,
                ErrorMessage.INVALID_VLAN_CONFIGURATION,
                ErrorCode.INVALID_VLAN_CONFIGURATION
              );
            }
          }

          ranges.push({start, end});

          // Expand range into individual VLANs
          for (let vlan = start; vlan <= end; vlan++) {
            vlanSet.add(vlan);
          }
        }
      }

      // Check if untaggedVlan is in any tagged VLAN range
      if (vlanSet.has(untaggedVlan)) {
        this.errorWithPrefix(logPrefix, `validateTaggedUntaggedVlans:user:${identId} Error: Untagged VLAN found in tagged VLAN ranges`);
        Util.throwCustomError(
          422,
          ErrorMessage.INVALID_VLAN_CONFIGURATION,
          ErrorCode.INVALID_VLAN_CONFIGURATION
        );
      }

    } catch (e) {
      this.errorWithPrefix(
        logPrefix,
        `validateTaggedUntaggedVlans: Error while validating tagged/untagged VLANs: `, e
      );
      Util.throwInternalError(e);
    }
  }

  /**
   * Validates that the provided untaggedVlan (native VLAN) does not already
   * exist on any port of the specified infrastructures. If a duplicate is found,
   * throws a validation error.
   *
   * This checks current assignments via WiredPortNetworkMapping joined with Network
   * and inspects `configuration.general.untaggedVlan` of those networks.
   */
  async validateDuplicateNativeVlanOnPorts(
    network: any,
    wiredInfrastructure: any[],
    identId: any,
    logPrefix: string = ''
  ) {
    try {
      this.infoWithPrefix(logPrefix, `validateDuplicateNativeVlanOnPorts:user:${identId}`);

      if (!network?.configuration?.general) {
        return; // Nothing to validate
      }

      const untaggedVlan = network?.configuration?.general?.untaggedVlan;
      if (!untaggedVlan) {
        return; // No native VLAN specified
      }

      if (!Array.isArray(wiredInfrastructure) || wiredInfrastructure.length === 0) {
        return; // No infrastructure ports to validate
      }

      const currentNetworkId = network?.networkId;

      const conflicts: Array<{infraItemId: number; portId: number; networkId: number}> = [];

      // Check each infrastructure for any port having a network with same native VLAN
      for (const item of wiredInfrastructure) {
        const infraItemId = Number(item?.infraItemId);
        if (!Number.isInteger(infraItemId) || infraItemId <= 0) continue;

        const sql = `
          SELECT wpnm.infra_item_id, wpnm.port_id, n.network_id,
                 (n.configuration->'general'->>'untaggedVlan')::int AS untagged_vlan
          FROM public."WiredPortNetworkMapping" wpnm
          JOIN public."Network" n ON n.network_id = wpnm.network_id
          WHERE wpnm.infra_item_id = $1
            AND n.is_active = true
            ${currentNetworkId ? 'AND n.network_id <> $2' : ''}
        `;

        const params = currentNetworkId ? [infraItemId, currentNetworkId] : [infraItemId];
        const rows: any = await this.wiredPortNetworkMappingRepository.execute(sql, params);
        const rowsArr: any[] = Array.isArray(rows) ? rows : [];

        for (const row of rowsArr) {
          const rowUntagged = Number(row?.untagged_vlan);
          if (Number.isInteger(rowUntagged) && rowUntagged === Number(untaggedVlan)) {
            conflicts.push({
              infraItemId: Number(row?.infra_item_id),
              portId: Number(row?.port_id),
              networkId: Number(row?.network_id)
            });
          }
        }
      }

      if (conflicts.length > 0) {
        this.errorWithPrefix(logPrefix, `validateDuplicateNativeVlanOnPorts:user:${identId} Duplicate native VLAN ${untaggedVlan} found on ports: ${JSON.stringify(conflicts)}`);
        Util.throwCustomError(
          422,
          ErrorMessage.DUPLICATE_NATIVE_VLAN,
          ErrorCode.DUPLICATE_NATIVE_VLAN
        );
      }

    } catch (e) {
      this.errorWithPrefix(
        logPrefix,
        `validateDuplicateNativeVlanOnPorts: Error while validating duplicate native VLAN: `, e
      );
      Util.throwInternalError(e);
    }
  }

  /**
   * Validates that the provided untaggedVlan (native VLAN) does not already
   * exist on any venue-level port mapping of the specified wired venues.
   */
  async validateDuplicateNativeVlanOnVenuePorts(
    network: any,
    wiredVenues: any[],
    identId: any,
    logPrefix: string = ''
  ) {
    try {
      this.infoWithPrefix(logPrefix, `validateDuplicateNativeVlanOnVenuePorts:user:${identId}`);

      if (!network?.configuration?.general) return;

      const untaggedVlan = network?.configuration?.general?.untaggedVlan;
      if (!untaggedVlan) return;
      if (!Array.isArray(wiredVenues) || wiredVenues.length === 0) return;

      const currentNetworkId = network?.networkId;
      const conflicts: Array<{venueId: number; infraTypeId: number; portId: number; networkId: number}> = [];

      for (const venue of wiredVenues) {
        const venueId = Number(venue?.venueId);
        if (!Number.isInteger(venueId) || venueId <= 0) continue;

        for (const infraType of (venue.infraTypes || [])) {
          const infraTypeId = Number(infraType?.infraTypeId);
          if (!Number.isInteger(infraTypeId) || infraTypeId <= 0) continue;

          const portIds = infraType.portIds || (infraType.portNumber ? [infraType.portNumber] : []);
          for (const portId of portIds) {
            const sql = `
              SELECT vnpm.venue_id, vnpm.infra_type_id, vnpm.port_id, n.network_id,
                     (n.configuration->'general'->>'untaggedVlan')::int AS untagged_vlan
              FROM public."VenueNetworkPortMapping" vnpm
              JOIN public."Network" n ON n.network_id = vnpm.network_id
              WHERE vnpm.venue_id = $1
                AND vnpm.infra_type_id = $2
                AND vnpm.port_id = $3
                AND n.is_active = true
                ${currentNetworkId ? 'AND n.network_id <> $4' : ''}
            `;
            const params = currentNetworkId
              ? [venueId, infraTypeId, portId, currentNetworkId]
              : [venueId, infraTypeId, portId];

            const rows: any = await this.venueNetworkPortMappingRepository.execute(sql, params);
            const rowsArr = Array.isArray(rows) ? rows : [];

            for (const row of rowsArr) {
              const rowUntagged = Number(row?.untagged_vlan);
              if (Number.isInteger(rowUntagged) && rowUntagged === Number(untaggedVlan)) {
                conflicts.push({
                  venueId: Number(row?.venue_id),
                  infraTypeId: Number(row?.infra_type_id),
                  portId: Number(row?.port_id),
                  networkId: Number(row?.network_id)
                });
              }
            }
          }
        }
      }

      if (conflicts.length > 0) {
        this.errorWithPrefix(logPrefix, `validateDuplicateNativeVlanOnVenuePorts:user:${identId} Duplicate native VLAN ${untaggedVlan} found on venue ports: ${JSON.stringify(conflicts)}`);
        Util.throwCustomError(
          422,
          ErrorMessage.DUPLICATE_NATIVE_VLAN,
          ErrorCode.DUPLICATE_NATIVE_VLAN
        );
      }

    } catch (e) {
      this.errorWithPrefix(
        logPrefix,
        `validateDuplicateNativeVlanOnVenuePorts: Error while validating duplicate native VLAN on venue ports: `, e
      );
      Util.throwInternalError(e);
    }
  }

  async validateV2NetworkRequest(network: any, identId: any, logPrefix: string = '') {

    try {
      this.infoWithPrefix(logPrefix, `validateV2NetworkRequest:user:${identId} network: ${JSON.stringify(network)}`);

      if (!network) {
        this.errorWithPrefix(logPrefix, `validateV2NetworkRequest:user:${identId} Error: No body sent by user ${identId}`)
        Util.throwCustomError(
          400,
          ErrorMessage.EMPTY_BODY,
          ErrorCode.EMPTY_BODY
        );
      }

      if (Object.keys(network).length == 0) {
        this.errorWithPrefix(logPrefix, `validateV2NetworkRequest:user:${identId} Error: ${ErrorMessage.EMPTY_BODY}`)
        Util.throwCustomError(
          400,
          ErrorMessage.EMPTY_BODY,
          ErrorCode.EMPTY_BODY
        );
      }

      if (!network.hasOwnProperty('configuration')) {
        this.errorWithPrefix(logPrefix, `validateV2NetworkRequest:user:${identId} Error: general configuration is required`)
        Util.throwCustomError(
          422,
          ErrorMessage.REQUIRED_PARAMS,
          ErrorCode.REQUIRED_PARAMS
        );
      }

      if (!network.hasOwnProperty('networkServiceType')) {
        this.errorWithPrefix(logPrefix, `validateV2NetworkRequest:user:${identId} Error: networkServiceType is required`)
        Util.throwCustomError(
          422,
          ErrorMessage.NETWORK_SERVICE_TYPE_REQUIRED,
          ErrorCode.NETWORK_SERVICE_TYPE_REQUIRED
        );
      }

      // Validate tagged/untagged VLAN configuration
      if (network?.configuration?.general) {
        await this.validateTaggedUntaggedVlans(network, identId, logPrefix);
      }

      if (network?.configuration) {

        if (network?.configuration.hasOwnProperty('wireless')) {
          await this.validateWirelessNetworkConfiguration(network.configuration.wireless, network.networkServiceType, identId, logPrefix);
        }

        if (network?.configuration.hasOwnProperty('wired') && network.configuration.wired) {
          await this.validateWiredNetworkConfiguration(network.configuration.wired, network.networkServiceType, identId, logPrefix);
        }
      }

      // Validate passphrases for MULTI_PASSPHRASE network type
      if (network?.configuration?.wireless?.networkType === WIRELESS_NETWORK_TYPES_NAME_MAPPING.MULTI_PASSPHRASE) {
        await this.validateMultiPassphraseNetwork(network, identId, logPrefix);
      }

      if (network?.networkId && network.networkServiceType === 'PERSONAL_AREA_NETWORK' && network?.configuration?.wireless?.networkType === WIRELESS_NETWORK_TYPES_NAME_MAPPING.MPSK_SERVICE) {
        await this.validateVlanforPAN(network, identId, logPrefix);
      }

      // Ensure native VLAN is unique across any port on the target infrastructures
      if (Array.isArray(network?.wiredInfrastructure) && network.wiredInfrastructure.length > 0) {
        await this.validateDuplicateNativeVlanOnPorts(network, network.wiredInfrastructure, identId, logPrefix);
      }

      // Also validate duplicate native VLAN for wired venue port mappings
      if (Array.isArray(network?.wiredVenues) && network.wiredVenues.length > 0) {
        await this.validateDuplicateNativeVlanOnVenuePorts(network, network.wiredVenues, identId, logPrefix);
      }

    } catch (e) {
      this.errorWithPrefix(
        logPrefix,
        `validateV2NetworkRequest: Error while validating request : `, e
      );
      Util.throwInternalError(e);
    }
  }

  async validateVlanforPAN(network: any, identId: any, logPrefix: string = '') {
    try {
      this.infoWithPrefix(logPrefix, `validateVlanforPAN:user:${identId} network: ${JSON.stringify(network)}`);
      let inputVlans = network?.configuration?.general?.taggedVlan || [];
      let panVlans = await this.readerDataSource.execute(`select array_agg(distinct vlan) as vlans from "pan" where network_id = $1 and is_active = true`, [network.networkId]);

      const vlanSet = new Set<number>();

      if (Array.isArray(inputVlans)) {
        for (const v of inputVlans) {
          if (v == null) continue;
          if (typeof v === 'number') {
            vlanSet.add(v);
          } else if (typeof v === 'object') {
            const start = Number(v.start);
            const end = Number(v.end);
            if (Number.isInteger(start) && Number.isInteger(end) && start <= end) {
              for (let x = start; x <= end; x++) vlanSet.add(x);
            } else {
              this.errorWithPrefix(logPrefix, `validateVlanforPAN:user:${identId} Invalid VLAN range: ${JSON.stringify(v)}`);
            }
          }
        }
      }

      const dbVlansArr = (Array.isArray(panVlans) && panVlans[0]?.vlans) ? panVlans[0].vlans : [];
      const missing: number[] = [];
      for (const pv of dbVlansArr || []) {
        if (!vlanSet.has(Number(pv))) missing.push(Number(pv));
      }

      if (missing.length > 0) {
        this.errorWithPrefix(logPrefix, `validateVlanforPAN:user:${identId} Error: ${ErrorMessage.INVALID_VLAN_FOR_PAN} Missing VLANs: ${missing.join(', ')}`);
        Util.throwCustomError(
          422,
          ErrorMessage.INVALID_VLAN_FOR_PAN,
          ErrorCode.INVALID_VLAN_FOR_PAN
        );
      }

    } catch (e) {
      this.errorWithPrefix(
        logPrefix,
        `validateVlanforPAN: Error while validating vlan for pan : `, e
      );
      Util.throwInternalError(e);
    }
  }

  async validateNetworkRequest(network: any, identId: any, logPrefix: string = '') {

    try {
      this.infoWithPrefix(logPrefix, `validateNetworkRequest:user:${identId} network: ${JSON.stringify(network)}`);

      if (!network) {
        this.errorWithPrefix(logPrefix, `validateNetworkRequest:user:${identId} Error: No body sent by user ${identId}`)
        Util.throwCustomError(
          400,
          ErrorMessage.EMPTY_BODY,
          ErrorCode.EMPTY_BODY
        );
      }

      if (Object.keys(network).length == 0) {
        this.errorWithPrefix(logPrefix, `validateNetworkRequest:user:${identId} Error: ${ErrorMessage.EMPTY_BODY}`)
        Util.throwCustomError(
          400,
          ErrorMessage.EMPTY_BODY,
          ErrorCode.EMPTY_BODY
        );
      }

      if (network?.networkName !== network?.configuration?.name) {
        this.errorWithPrefix(logPrefix, `validateNetworkRequest:user:${identId} Error: Network Name and SSID doesn't match '${network?.networkName}' and '${network?.configuration?.name}'`)
        Util.throwCustomError(
          422,
          ErrorMessage.SSID_NOT_MATCH,
          ErrorCode.SSID_NOT_MATCH
        );
      }

      if (network.configuration.clientIsolation != 'NETWORK' && network.configuration.allowedMacs?.length > 0) {
        this.errorWithPrefix(logPrefix, `validateNetworkRequest:user:${identId} Error: ${ErrorMessage.CLIENT_ISOLATION_FOR_NETWORK}`);
        Util.throwCustomError(
          422,
          ErrorMessage.CLIENT_ISOLATION_FOR_NETWORK,
          ErrorCode.CLIENT_ISOLATION_FOR_NETWORK
        );
      }

      const isPassphrase: boolean = await this.networkTypeCache.isPassphrase(network.networkTypeId)

      const isPublic: boolean = await this.networkTypeCache.isPublic(network.networkTypeId)

      const isEnterprise_AAA: boolean = await this.networkTypeCache.isEnterprise_AAA(network.networkTypeId)

      const isMPSK_AAA: boolean = await this.networkTypeCache.isMPSK_AAA(network.networkTypeId)

      const isMPSK_Service: boolean = await this.networkTypeCache.isMPSK_Service(network.networkTypeId)

      if (network?.configuration?.wifiBands.includes("6G") && (isPublic || isEnterprise_AAA)) {
        this.errorWithPrefix(
          logPrefix,
          `validateNetworkRequest:user:${identId} Error: You cannot enable 6G Band in this network, as this network type is ${isPublic ? 'Public' : 'Enterprise AAA'}`
        );
        Util.throwCustomError(
          400,
          ErrorMessage.G6_NOT_SUPPORTED,
          ErrorCode.G6_NOT_SUPPORTED
        );
      }

      if ((isEnterprise_AAA || isMPSK_AAA) && network?.configuration?.captive) {
        this.errorWithPrefix(
          logPrefix,
          `validateNetworkRequest:user:${identId} Error: Captive portal is not supported by these network types ${isEnterprise_AAA ? 'Enterprise AAA' : 'MPSK AAA'}`
        );
        Util.throwCustomError(
          400,
          ErrorMessage.CAPTIVE_NOT_SUPPORTED,
          ErrorCode.CAPTIVE_NOT_SUPPORTED
        );
      }

      if (isEnterprise_AAA) {
        if (!network.configuration.securityType) {
          this.errorWithPrefix(
            logPrefix,
            `validateNetworkRequest:user:${identId} Error: Security type is required for Enterprise AAA`
          );
          Util.throwCustomError(
            422,
            ErrorMessage.SECURITY_TYPE_REQUIRED,
            ErrorCode.SECURITY_TYPE_REQUIRED
          );
        }
      }

      if (isPassphrase) {
        await this.validatePassPhraseNetwork(network, identId, logPrefix);
      } else if (isPublic) {
        await this.validateOpenNetwork(network, identId, logPrefix);
      }


      if (isMPSK_AAA || isEnterprise_AAA) {

        if (network?.configuration?.password) {
          this.errorWithPrefix(
            logPrefix,
            `validateNetworkRequest:user:${identId} Error: Password is not required for MPSK and Enterprise AAA`
          );
          Util.throwCustomError(
            422,
            ErrorMessage.PASSWORD_NOT_REQUIRED,
            ErrorCode.PASSWORD_NOT_REQUIRED
          );
        }

        await this.validateExternalServer(network, identId, logPrefix);

      } else {
        if (network?.configuration?.roamingOKC) {
          this.errorWithPrefix(
            logPrefix,
            `validateNetworkRequest:user:${identId} Error: OKC is supported by these network types 'MPSK AAA' and 'Enterprise AAA'`
          );
          Util.throwCustomError(
            422,
            ErrorMessage.OKC_NOT_SUPPORTED,
            ErrorCode.OKC_NOT_SUPPORTED
          );
        }
      }

      const networkTypeObj = await this.networkTypeCache.get(
        network.networkTypeId
      );
      this.debugWithPrefix(
        logPrefix,
        `networkTypeObj: ${JSON.stringify(networkTypeObj)}`
      );
      if (!networkTypeObj) {
        this.errorWithPrefix(
          logPrefix,
          `validateNetworkRequest:user:${identId} Error: ${ErrorMessage.NETWORKTYPE_NOT_FOUND}`
        );
        Util.throwCustomError(
          422,
          ErrorMessage.NETWORKTYPE_NOT_FOUND,
          ErrorCode.NETWORKTYPE_NOT_FOUND
        );
      }


    } catch (e) {
      this.errorWithPrefix(
        logPrefix,
        `validateNetworkRequest: Error while validating request : `, e
      );
      Util.throwInternalError(e);
    }
  }

  async createVenueNetworks(venues: any, networkId: number, identityId: any, logPrefix: string = '') {
    try {

      this.infoWithPrefix(logPrefix, `createVenueNetworks: user:${identityId} venues ${JSON.stringify(venues)} networkId: ${networkId}`)

      if (!venues || (Array.isArray(venues) && !venues.length)) {
        return;
      }

      const defaultBands = ["2G", "5G"];
      const params: any[] = [];
      const valuesSql = venues
        .map((venueId: number, idx: number) => {
          params.push(networkId, venueId, defaultBands);
          const base = idx * 3;
          return `($${base + 1}, $${base + 2}, $${base + 3}::text[])`;
        })
        .join(',');

      const insertQuery = `
        INSERT INTO public."AttachedNetwork" (networkid, venueid, bands)
        VALUES ${valuesSql};
      `;

      this.infoWithPrefix(logPrefix, `createVenueNetworks: user:${identityId} query: ${insertQuery}`)

      let response = await this.attachedNetworkRepository.execute(insertQuery, params);
      return response;

    } catch (err) {
      this.errorWithPrefix(
        logPrefix,
        `createVenueNetworks: user:${identityId} Error while creating venue networks : `, err
      );
    }
  }

  async createVenueV2Networks(venues: any, networkId: number, identityId: any, logPrefix: string = '', options?: any) {
    try {

      this.infoWithPrefix(logPrefix, `createVenueV2Networks: user:${identityId} venues ${JSON.stringify(venues)} networkId: ${networkId}`)

      if (!venues || (Array.isArray(venues) && !venues.length)) {
        return;
      }

      const params: any[] = [];
      const valuesSql = venues.map((ven: any, i: any) => {
        // push params in order: networkId, venueId, bands
        params.push(networkId, ven.venueId, ven.bands);
        // Determine current indexes (1-based for SQL placeholders)
        const baseIdx = i * 3; // because we add 3 params per row
        return `($${baseIdx + 1}, $${baseIdx + 2}, $${baseIdx + 3}::text[])`;
      }).join(',');

      const insertSql = `
        INSERT INTO public."AttachedNetwork" (networkid, venueid, bands)
        VALUES ${valuesSql};
      `;

      this.infoWithPrefix(logPrefix, `createVenueV2Networks: user:${identityId} query: ${insertSql}`)


      let response = await this.attachedNetworkRepository.execute(insertSql, params, options);


      return response;

    } catch (err) {
      this.errorWithPrefix(
        logPrefix,
        `createVenueV2Networks: user:${identityId} Error while creating venue networks : `, err
      );
      throw err;
    }
  }

  async deleteVenueNetworks(venues: any, networkId: number, identityId: any, logPrefix: string = '', options?: any) {
    try {

      this.infoWithPrefix(logPrefix, `deleteVenueNetworks: user:${identityId} venues ${JSON.stringify(venues)} networkId: ${networkId}`)

      if (!venues || (Array.isArray(venues) && !venues.length)) {
        this.errorWithPrefix(
          logPrefix,
          `deleteVenueNetworks: user:${identityId} Error: No venues found`
        );
        return;
      }

      const venueIds = venues.map((id: any) => Number(id)).filter((id: any) => Number.isInteger(id) && id > 0);

      if (!venueIds || (Array.isArray(venueIds) && !venueIds.length)) {
        this.errorWithPrefix(
          logPrefix,
          `deleteVenueNetworks: user:${identityId} Error: No venues found`
        );
        return;
      }

      const deleteQuery = `delete from public."AttachedNetwork" where venueid = ANY($1::int[]) and networkid = $2`;

      this.infoWithPrefix(logPrefix, `deleteVenueNetworks: user:${identityId} query: ${deleteQuery}`)

      let response = await this.attachedNetworkRepository.execute(deleteQuery, [venueIds, networkId], options);

      return response;

    } catch (err) {
      this.errorWithPrefix(
        logPrefix,
        `deleteVenueNetworks: user:${identityId} Error while deleting venue networks : `, err
      );
      throw err;
    }
  }

  async createInfraNetworks(infrastructures: any, networkId: number, identityId: any, logPrefix: string = '') {
    try {

      this.infoWithPrefix(logPrefix, `createInfraNetworks: user:${identityId} infrastructures ${JSON.stringify(infrastructures)} networkId: ${networkId}`)

      if (!infrastructures || (Array.isArray(infrastructures) && !infrastructures.length)) {
        this.errorWithPrefix(
          logPrefix,
          `createInfraNetworks: user:${identityId} Error: No infrastructures found`
        );
        return;
      }

      const defaultBands = ["2G", "5G"];
      const params: any[] = [];
      const valuesSql = infrastructures
        .map((infraId: number, i: number) => {
          params.push(networkId, infraId, defaultBands);
          const base = i * 3;
          return `($${base + 1}, $${base + 2}, $${base + 3}::text[])`;
        })
        .join(',');

      const insertQuery = `
        INSERT INTO public."InfraNetwork" (network_id, infra_item_id, bands)
        VALUES ${valuesSql};
      `;

      this.infoWithPrefix(logPrefix, `createInfraNetworks: user:${identityId} query: ${insertQuery}`)

      let response = await this.infrastructureRepository.execute(insertQuery, params);
      return response;

    } catch (err) {
      this.errorWithPrefix(
        logPrefix,
        `createInfraNetworks: user:${identityId} Error while creating infra networks : `, err
      );
    }
  }

  async deleteInfraNetworks(infrastructures: any, networkId: number, identityId: any, logPrefix: string = '', options?: any) {
    try {

      this.infoWithPrefix(logPrefix, `deleteInfraNetworks: user:${identityId} infrastructures ${JSON.stringify(infrastructures)} networkId: ${networkId}`)

      if (!infrastructures || (Array.isArray(infrastructures) && !infrastructures.length)) {
        this.errorWithPrefix(
          logPrefix,
          `deleteInfraNetworks: user:${identityId} Error: No infrastructures found`
        );
        return;
      }

      const infraIds = infrastructures.map((id: any) => Number(id)).filter((id: any) => Number.isInteger(id) && id > 0);

      if (!infraIds || (Array.isArray(infraIds) && !infraIds.length)) {
        this.errorWithPrefix(
          logPrefix,
          `deleteInfraNetworks: user:${identityId} Error: No infrastructures found`
        );
        return;
      }

      const deleteQuery = `delete from public."InfraNetwork" where infra_item_id = ANY($1::int[]) and network_id = $2`;

      this.infoWithPrefix(logPrefix, `deleteInfraNetworks: user:${identityId} query: ${deleteQuery}`)

      let response = await this.infrastructureRepository.execute(deleteQuery, [infraIds, networkId], options);
      return response;

    } catch (err) {
      this.errorWithPrefix(
        logPrefix,
        `deleteInfraNetworks: user:${identityId} Error while deleting infra networks : `, err
      );
      throw err;
    }
  }

  async createInfraV2Networks(infrastructures: any, networkId: number, identityId: any, logPrefix: string = '', options?: any) {
    try {

      this.infoWithPrefix(logPrefix, `createInfraV2Networks: user:${identityId} infrastructures ${JSON.stringify(infrastructures)} networkId: ${networkId}`)

      if (!infrastructures || (Array.isArray(infrastructures) && !infrastructures.length)) {
        this.errorWithPrefix(
          logPrefix,
          `createInfraV2Networks: user:${identityId} Error: No infrastructures found`
        );
        return;
      }

      const params: any[] = [];
      const valuesSql = infrastructures.map((inf: any, i: any) => {
        // push params in order: networkId, infraItemId, bands
        params.push(networkId, inf.infraItemId, inf.bands);
        // Determine current indexes (1-based for SQL placeholders)
        const baseIdx = i * 3; // because we add 3 params per row
        return `($${baseIdx + 1}, $${baseIdx + 2}, $${baseIdx + 3}::text[])`;
      }).join(',');

      const insertSql = `
        INSERT INTO public."InfraNetwork" (network_id, infra_item_id, bands)
        VALUES ${valuesSql};
      `;

      this.infoWithPrefix(logPrefix, `createInfraV2Networks: user:${identityId} query: ${insertSql}`)

      let response = await this.infrastructureRepository.execute(insertSql, params, options);

      return response;

    } catch (err) {
      this.errorWithPrefix(
        logPrefix,
        `createInfraV2Networks: user:${identityId} Error while creating infra networks : `, err
      );
      throw err;
    }
  }

  async updateVenueV2NetworkBands(venues: any, networkId: number, identityId: any, logPrefix: string = '', options?: any) {
    try {
      this.infoWithPrefix(logPrefix, `updateVenueV2NetworkBands: user:${identityId} venues ${JSON.stringify(venues)} networkId: ${networkId}`);

      if (!venues || (Array.isArray(venues) && !venues.length)) {
        this.errorWithPrefix(logPrefix, `updateVenueV2NetworkBands: user:${identityId} Error: No venues found`);
        return;
      }

      const params: any[] = [];

      const valuesSql = venues
        .map((venue: any, i: number) => {
          if (!venue?.venueId || !venue?.bands) return null;

          // push params in order: networkId, venueId, bands
          params.push(Number(networkId), Number(venue.venueId), venue.bands);

          // Each iteration adds 3 params
          const baseIdx = i * 3;

          // SQL placeholders
          return `($${baseIdx + 1}::int, $${baseIdx + 2}::int, $${baseIdx + 3}::text[])`;
        })
        .filter(Boolean) // remove null rows
        .join(',\n      ');

      this.infoWithPrefix(logPrefix, `updateVenueV2NetworkBands: user:${identityId} valuesSql: ${valuesSql}`)

      if (!valuesSql) return;

      const sql = `
        UPDATE public."AttachedNetwork" AS inw
        SET bands = v.bands
        FROM (
            VALUES
              ${valuesSql}
        ) AS v(networkid, venueid, bands)
        WHERE inw.networkid = v.networkid
          AND inw.venueid = v.venueid;
      `;

      this.infoWithPrefix(logPrefix, `updateVenueV2NetworkBands: user:${identityId} query: ${sql}`)

      // Execute once
      await this.attachedNetworkRepository.execute(sql, params, options);

      this.infoWithPrefix(logPrefix, `updateVenueV2NetworkBands: user:${identityId} Updated ${venues.length} venue band configurations`);
    } catch (err) {
      this.errorWithPrefix(logPrefix, `updateVenueV2NetworkBands: user:${identityId} Error while updating venue network bands: `, err);
      throw err;
    }
  }

  async updateInfraV2NetworkBands(infrastructures: any, networkId: number, identityId: any, logPrefix: string = '', options?: any) {
    try {
      this.infoWithPrefix(logPrefix, `updateInfraV2NetworkBands: user:${identityId} infrastructures ${JSON.stringify(infrastructures)} networkId: ${networkId}`);

      if (!infrastructures || (Array.isArray(infrastructures) && !infrastructures.length)) {
        this.errorWithPrefix(logPrefix, `updateInfraV2NetworkBands: user:${identityId} Error: No infrastructures found`);
        return;
      }

      const params: any[] = [];

      const valuesSql = infrastructures
        .map((inf: any, i: number) => {
          if (!inf?.infraItemId || !inf?.bands) return null;

          // push params in order: networkId, infraItemId, bands
          params.push(Number(networkId), Number(inf.infraItemId), inf.bands);

          // Each iteration adds 3 params
          const baseIdx = i * 3;

          // SQL placeholders
          return `($${baseIdx + 1}::int, $${baseIdx + 2}::int, $${baseIdx + 3}::text[])`;
        })
        .filter(Boolean) // remove null rows
        .join(',\n      ');

      this.infoWithPrefix(logPrefix, `updateInfraV2NetworkBands: user:${identityId} valuesSql: ${valuesSql}`)

      if (!valuesSql) return;

      const sql = `
        UPDATE public."InfraNetwork" AS inw
        SET bands = v.bands
        FROM (
            VALUES
              ${valuesSql}
        ) AS v(network_id, infra_item_id, bands)
        WHERE inw.network_id = v.network_id
          AND inw.infra_item_id = v.infra_item_id;
      `;

      this.infoWithPrefix(logPrefix, `updateInfraV2NetworkBands: user:${identityId} query: ${sql}`)

      // Execute once
      await this.infraNetworkRepository.execute(sql, params, options);


      this.infoWithPrefix(logPrefix, `updateInfraV2NetworkBands: user:${identityId} Updated ${infrastructures.length} infra band configurations`);
    } catch (err) {
      this.errorWithPrefix(logPrefix, `updateInfraV2NetworkBands: user:${identityId} Error while updating infra network bands: `, err);
      throw err;
    }
  }

  async unassignSameVenueNetwork(venues: any, orgId: any, networkName: any, newNetworkId: any, identId: any, logPrefix: string = '', options?: any) {
    try {
      this.infoWithPrefix(logPrefix, `unassignSameVenueNetwork: user:${identId} Venues ${JSON.stringify(venues)} orgId: ${orgId} networkName: ${networkName} newNetworkId: ${newNetworkId}`);

      if (!venues || (Array.isArray(venues) && !venues.length)) {
        this.errorWithPrefix(
          logPrefix,
          `unassignSameVenueNetwork: user:${identId} Error: No venues found`
        );
        return;
      }

      await Promise.all(venues.map(async (venueId: any) => {

        // Use parameterized query to prevent SQL injection
        const selectQuery = `select network_name,network_id from public."Network" network
          inner join (select networkid from public."AttachedNetwork" where venueid = $1) net
          on network.network_id = net.networkid
          where network.network_name = $2 and network.network_id != $3 and network.is_active = true`;

        this.infoWithPrefix(logPrefix, `unassignSameVenueNetwork: user:${identId} selectQuery: ${selectQuery}`);

        let networkList: any = await this.networkRepository.execute(selectQuery, [venueId, networkName, newNetworkId], options);

        this.infoWithPrefix(logPrefix, `unassignSameVenueNetwork: user:${identId} networks: ${JSON.stringify(networkList)}`);

        networkList = Util.sanitizeNumericArray(networkList.map((net: any) => net.network_id));

        if (networkList.length > 0) {
          const placeholders = networkList.map((_: any, i: number) => `$${i + 2}`).join(',');
          const deleteQuery = `delete from public."AttachedNetwork" where venueid = $1 and networkid in (${placeholders})`;

          await this.attachedNetworkRepository.execute(deleteQuery, [venueId, ...networkList], options);

          this.infoWithPrefix(logPrefix, `unassignSameVenueNetwork: user:${identId} deleted network from venueId: ${venueId}`);
        }

      }))

    } catch (e) {
      this.errorWithPrefix(
        logPrefix,
        `unassignSameVenueNetwork: user:${identId} Error while removing same venue networks : `, e
      );
      Util.throwInternalError(e);
    }
  }


  async unassignSameInfraNetwork(infrastructures: any, orgId: any, networkName: any, newNetworkId: any, identId: any, logPrefix: string = '', options?: any) {
    try {
      this.infoWithPrefix(logPrefix, `unassignSameInfraNetwork: user:${identId} infrastructures ${JSON.stringify(infrastructures)} orgId: ${orgId} networkName: ${networkName} newNetworkId: ${newNetworkId}`);

      if (!infrastructures || (Array.isArray(infrastructures) && !infrastructures.length)) {
        this.errorWithPrefix(
          logPrefix,
          `unassignSameInfraNetwork: user:${identId} Error: No infrastructures found`
        );
        return;
      }

      await Promise.all(infrastructures.map(async (infraId: any) => {

        // Use parameterized query to prevent SQL injection
        const selectQuery = `select network_name,network.network_id from public."Network" network
          inner join (select network_id from public."InfraNetwork" where infra_item_id = $1) net
          on network.network_id = net.network_id
          where network.network_name = $2 and network.network_id != $3 and network.is_active = true`;

        this.infoWithPrefix(logPrefix, `unassignSameNetwork: InfraItemId ${infraId} selectQuery: ${selectQuery}`);

        let networkList: any = await this.networkRepository.execute(selectQuery, [infraId, networkName, newNetworkId], options);

        this.infoWithPrefix(logPrefix, `unassignSameNetwork: InfraItemId ${infraId} networks: ${JSON.stringify(networkList)}`);

        networkList = Util.sanitizeNumericArray(networkList.map((net: any) => net.network_id));

        if (networkList.length > 0) {
          const placeholders = networkList.map((_: any, i: number) => `$${i + 2}`).join(',');
          const deleteQuery = `delete from public."InfraNetwork" where infra_item_id = $1 and network_id in (${placeholders})`;

          await this.infrastructureRepository.execute(deleteQuery, [infraId, ...networkList], options);
          this.infoWithPrefix(logPrefix, `unassignSameNetwork: infraItemId ${infraId} orgId: ${orgId} networkName: ${networkName} deleted network from infraItemId: ${infraId}`);
        }

      }))

    } catch (e) {
      this.errorWithPrefix(
        logPrefix,
        `unassignSameInfraNetwork: user:${identId} Error while removing same Infra networks : `, e
      );
      Util.throwInternalError(e);
    }
  }

  async unassignSameNetwork(venues: any, orgId: any, networkName: any, newNetworkId: any, infrastructures: any, identId: any, logPrefix: string = '', options?: any) {
    try {
      this.infoWithPrefix(logPrefix, `unassignSameNetwork: user:${identId} Venues ${JSON.stringify(venues)} orgId: ${orgId} networkName: ${networkName} newNetworkId: ${newNetworkId} infrastructures: ${JSON.stringify(infrastructures)}`);

      var ven = _.cloneDeep(venues);;
      var infras = _.cloneDeep(infrastructures);

      await this.unassignSameVenueNetwork(ven, orgId, networkName, newNetworkId, identId, logPrefix, options);

      await this.unassignSameInfraNetwork(infras, orgId, networkName, newNetworkId, identId, logPrefix, options);

    } catch (e) {
      this.errorWithPrefix(
        logPrefix,
        `unassignSameNetwork: user:${identId} Error while removing same networks : `, e
      );
      Util.throwInternalError(e);
    }
  }

  async buildSSIDs(infraData: any, atf: boolean, identId: any, venueData: any, logPrefix: string = '') {
    try {
      this.infoWithPrefix(logPrefix, `buildSSIDs: user:${identId} infraData: ${JSON.stringify(infraData)} venueData: ${JSON.stringify(venueData)} atf: ${atf}`);

      let ntkAlert = false;
      let venueId = infraData.venueId;
      let infraItemId = infraData.infraItemId;

      const networksAttached = await Promise.all([
        this.infraNetworkRepository.find({where: {infraItemId: infraItemId}}),
        this.attachedNetworkRepository.find({where: {venueId: venueId}})
      ])

      this.infoWithPrefix(logPrefix, `buildSSIDs: user:${identId} venueId ${venueId} attachednetworks: ${JSON.stringify(networksAttached[0])}`);
      this.infoWithPrefix(logPrefix, `buildSSIDs: user:${identId} infraItemId ${infraItemId}  attachednetworks: ${JSON.stringify(networksAttached[1])}`);

      let infraNets = networksAttached[0].map((net: any) => net.networkId);
      let venueNets = networksAttached[1].map((net: any) => {
        if (!infraNets.includes(net.networkId) && net.networkId) {
          return net.networkId;
        }
      });

      let infraSets = new Set(infraNets);
      let venueSets = new Set(venueNets);

      infraNets = Array.from(infraSets);
      venueNets = Array.from(venueSets);

      let infraWifiMap = {} as any;
      let venueWifiMap = {} as any;

      networksAttached[0].forEach((net: any) => {
        if (net?.bands && net.bands.length > 0) {
          infraWifiMap[net.networkId] = net.bands;
        }
      })

      networksAttached[1].forEach((net: any) => {
        if (net?.bands && net.bands.length > 0 && !infraNets.includes(net.networkId)) {
          venueWifiMap[net.networkId] = net.bands;
        }
      })

      var networksRemoveFromVenue = 0;
      var venueNetworks = _.cloneDeep(venueNets);

      this.infoWithPrefix(logPrefix, `buildSSIDs: user:${identId} venueId ${venueId} count: ${venueNets.length} networks: ${JSON.stringify(venueNets)}`);
      this.infoWithPrefix(logPrefix, `buildSSIDs: user:${identId} infraItemId ${infraItemId} count: ${infraNets.length} networks: ${JSON.stringify(infraNets)}`);

      if ((infraNets.length + venueNets.length) > NUMBER_OF_SSID) {
        networksRemoveFromVenue = (venueNets.length + infraNets.length) - NUMBER_OF_SSID;

        this.infoWithPrefix(logPrefix, `buildSSIDs: user:${identId} infraItemId: ${infraItemId} networksRemoveFromVenue ${networksRemoveFromVenue}`);

        if ((!infraData.networkAlert)) {

          let netId: any = venueNets.slice().sort((a, b) => b - a).slice(0, networksRemoveFromVenue);
          venueNetworks = venueNetworks.filter((networkId: any) => !netId.includes(networkId));

          const remaningNetworks = await this.networkRepository.find({
            where: {
              networkId: {inq: netId},
              isActive: true,
            }
          })

          this.infoWithPrefix(logPrefix, `buildSSIDs: user:${identId} infraItemId: ${infraItemId} networksUnassigned ${JSON.stringify(remaningNetworks)}`);

          let netNames = remaningNetworks.map((net: any) => net.networkName);

          this.cloudEventUtil.createNetworkAlarm(infraData, netNames, identId);
          ntkAlert = true;
          this.infrastructureRepository.updateById(infraItemId, {networkAlert: true});

        }
      }

      if ((!ntkAlert) && infraData.networkAlert) {
        this.cloudEventUtil.createAlertAck(infraData, identId);
        this.infrastructureRepository.updateById(infraItemId, {networkAlert: false});
      }


      let networksData = await Promise.all([
        infraNets.length > 0 ? this.networkRepository.find({
          where: {networkId: {inq: infraNets}, isActive: true},
          limit: NUMBER_OF_SSID
        }) : Promise.resolve([]),
        venueNetworks.length > 0 ? this.networkRepository.find({
          where: {networkId: {inq: venueNetworks}, isActive: true},
          order: ['networkId ASC']
        }) : Promise.resolve([]),

      ])

      let createNets = [] as any;
      let presentNetworkNames = [] as any;

      networksData[0].map((net: any) => {
        if (!presentNetworkNames.includes(net.networkName)) {
          presentNetworkNames.push(net.networkName);
          let clonedNet: any = _.cloneDeep(net);
          if (infraWifiMap[net.networkId]) {
            clonedNet.bands = infraWifiMap[net.networkId];
          }
          createNets.push(clonedNet);
        }
      })

      networksData[1].map((net: any) => {
        if (!presentNetworkNames.includes(net.networkName)) {
          presentNetworkNames.push(net.networkName);
          let clonedNet: any = _.cloneDeep(net);
          if (venueWifiMap[net.networkId]) {
            clonedNet.bands = venueWifiMap[net.networkId];
          }
          createNets.push(clonedNet);
        }
      })

      this.infoWithPrefix(logPrefix, `buildSSIDs: user:${identId} infraItemId: ${infraItemId} venueNetworks ${JSON.stringify(networksData[1])}`);
      this.infoWithPrefix(logPrefix, `buildSSIDs: user:${identId} infraItemId: ${infraItemId} InfraNetworks ${JSON.stringify(networksData[0])}`);

      let mergedData = await this.mergeSSIDs(createNets, infraItemId, identId);
      this.infoWithPrefix(logPrefix, `buildSSIDs: user:${identId} infraItemId: ${infraItemId} mergedNetworks ${JSON.stringify(mergedData)}`);

      let interfaces = await this.createInterfaces(mergedData, atf, venueData, infraData, logPrefix);

      this.infoWithPrefix(logPrefix, `buildSSIDs: user:${identId} infraItemId: ${infraItemId} interfaces ${JSON.stringify(interfaces)}`);

      return interfaces

    } catch (e) {
      this.errorWithPrefix(
        logPrefix,
        `unassignSameNetwork: user:${identId} Error while removing same networks :  `, e
      );
      Util.throwInternalError(e);
    }
  }

  async mergeSSIDs(networks: any, infraItemId: any, identityId: any, logPrefix: string = '') {

    try {

      this.infoWithPrefix(logPrefix, `mergeSSIDs: user:${identityId} infraItemId: ${infraItemId} networks ${JSON.stringify(networks)}`)

      var networkAttached = {} as any;
      var vlanSSID = [] as any;
      var nonVlanSSID = [] as any;
      if (
        !networks ||
        (networks && !Array.isArray(networks)) ||
        (networks && Array.isArray(networks) && !networks.length)
      ) {
        networkAttached.vlanNetworks = vlanSSID;
        networkAttached.nonVlanNetworks = nonVlanSSID;
        return networkAttached;
      }

      let blockedClientObj = {} as any;

      await networks.reduce(async (acc: any, networkPresent: any) => {

        await acc;
        let blockNetworkQuery = `select client.*,block.banned_date from public."BlockClient" client inner join (select * from public."BlockNetwork" where network_id = $1) block on block.block_client_id = client.block_client_id and client.is_active=true`

        let response = await this.networkRepository.execute(blockNetworkQuery, [networkPresent.networkId]);
        let macAddressArray = [] as any;

        response.map((client: any) => {macAddressArray.push(client.mac.replace(/.{2}/g, '$&:')?.slice(0, -1))});

        blockedClientObj[networkPresent.networkId] = macAddressArray
        return acc;
      }, {})

      this.infoWithPrefix(logPrefix, `mergeSSIDs: user:${identityId} infraItemId:${infraItemId} Blocked Addresses: ${JSON.stringify(blockedClientObj)}`);

      networks.map((networkPresent: any) => {
        var tempObj = {} as any;

        let newConf = _.cloneDeep(networkPresent.configuration);
        newConf.blockClients = blockedClientObj[networkPresent.networkId]
        newConf.networkId = (networkPresent.networkId) + '';
        if (networkPresent?.bands) {
          newConf.bands = networkPresent.bands;
        }

        let vlan = 0;

        if (networkPresent.configuration.vlan) {
          vlan = networkPresent.configuration.vlan;
        }

        if (networkPresent?.configuration && networkPresent?.configuration?.general && networkPresent?.configuration?.general?.untaggedVlan && networkPresent?.configuration?.general?.untaggedVlan != 1) {
          vlan = networkPresent.configuration.general.untaggedVlan;
        }

        if (vlan) {

          let presentVlan = vlanSSID.find(
            (vlanObj: any) => vlanObj.vlan === vlan
          );

          if (presentVlan) {
            presentVlan.ssids.push(newConf);
          } else {
            tempObj.vlan = vlan;
            tempObj.ssids = [newConf] as any;
            vlanSSID.push(tempObj);
          }
        } else {
          nonVlanSSID.push(newConf);
        }
      });

      networkAttached.vlanNetworks = vlanSSID;
      networkAttached.nonVlanNetworks = nonVlanSSID;

      this.infoWithPrefix(logPrefix, `mergeSSIDs: user:${identityId} infraItemId:${infraItemId} Networks to be created : ${JSON.stringify(networkAttached)}`);

      return networkAttached;


    } catch (err) {
      this.errorWithPrefix(
        logPrefix,
        `mergeSSIDs: user:${identityId} infraItemId: ${infraItemId} Error while merging infra networks :  `, err
      );
    }
  }


  clientIsolationBuilder(network: any, isolation: any, logPrefix: string = '') {

    try {
      this.infoWithPrefix(logPrefix, `clientIsolationBuilder: network: ${JSON.stringify(network)} isolation: ${JSON.stringify(isolation)}`);

      // if (isolation === "AP") {
      //   network["isolate-clients"] = true;
      //   network["isolate-hosts"] = true;
      //   network["isolate-network"] = false;
      // } else
      if (isolation === "NETWORK") {
        network["isolate-clients"] = true;
        network["isolate-hosts"] = false;
        network["isolate-network"] = true;
      } else if (isolation === "OFF") {
        delete network["proxy-arp"]
      }

      return network



    } catch (e) {
      this.errorWithPrefix(
        logPrefix,
        `clientIsolationBuilder: Error while building clientIsolationBuilder :  `, e
      );
      Util.throwInternalError(e);
    }
  }

  createBaseNetworkObject(network: any, ssidObj: any, atf: boolean, timeZoneOffset: number, logPrefix: string = '', mpskAuthToken?: any) {

    try {
      this.infoWithPrefix(logPrefix, `createBaseNetworkObject: network: ${JSON.stringify(network)} ssidObj : ${JSON.stringify(ssidObj)} atf: ${atf}`);

      if (network.hasOwnProperty("general")) {
        network = this.createBaseNetworkObjectV2(network, logPrefix);
        this.infoWithPrefix(logPrefix, `createBaseNetworkObject: converted network v2 to v1 : ${JSON.stringify(network)}`);

        if (Object.keys(network).length <= 2) {
          this.errorWithPrefix(logPrefix, `createBaseNetworkObject: network conversion v2 to v1 failed, returning empty object`);
          return;
        }
      }

      if (network?.schedule && network?.schedule.length > 0) {
        this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting ap-schedule`);
        ssidObj["ap-schedule"] = this.adjustScheduleByTimezone(network?.schedule, timeZoneOffset, logPrefix)
      }


      if (network?.blockClients?.length && !(network?.aaaMacAuth && network?.networkTypeId == 2)) {
        let blockConfig = JSON.parse(JSON.stringify(blockClientConfig));
        blockConfig["access-control-list"]["mac-address"] = network.blockClients;
        ssidObj["access-control-list"] = blockConfig["access-control-list"]
      }

      if (network?.captive && network?.captive?.enable) {
        this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting captive and services, and removing captive.enable`);
        delete network.captive.enable;
        ssidObj["captive"] = network.captive;
        ssidObj["services"] = ["captive"]
      }

      if (atf) {
        this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting airtime-bss-weight to 100`);
        ssidObj["airtime-bss-weight"] = 100;
      }

      if (network.networkTypeId == 3 && network.wifiBands?.includes('6G')) {
        this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting encryption.proto to mpsk-radius`);
        ssidObj.encryption.proto = 'mpsk-radius';
      }

      if (network.networkTypeId == 4) {
        this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting encryption.proto to ${enterpriseSecurityMapping[network.securityType]}`);
        ssidObj.encryption.proto = enterpriseSecurityMapping[network.securityType];
      }

      if (network.networkTypeId == 5 && network.networkId && mpskAuthToken) {
        this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting mpsk pan_db_name to network_${network.networkId}`);
        ssidObj['mpsk-ext-auth']['pan_db_name'] = `network_${network.networkId}`;
        ssidObj['mpsk-ext-auth']['auth_token'] = mpskAuthToken;
      }

      if (network.networkTypeId == 1) {
        this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting encryption.key and proto to ${passPhraseSecurityMapping[network.securityType]}`);
        ssidObj.encryption.key = network.password;
        ssidObj.encryption.proto = passPhraseSecurityMapping[network.securityType];

        if (ssidObj.encryption.proto == "sae") {
          this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting encryption.ieee80211w to required`);
          ssidObj.encryption.ieee80211w = "required"
        }
        else if (ssidObj.encryption.proto == "psk2") {
          if (network.ieee80211w) {
            this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting encryption.ieee80211w to ${network.ieee80211w}`);
            ssidObj.encryption.ieee80211w = network.ieee80211w
          } else {
            this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting encryption.ieee80211w to disabled`);
            ssidObj.encryption.ieee80211w = "disabled"
          }

        } else if (ssidObj.encryption.proto == "sae-mixed") {

          if (network.ieee80211w) {
            this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting encryption.ieee80211w to ${network.ieee80211w}`);
            ssidObj.encryption.ieee80211w = network.ieee80211w
          } else {
            this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting encryption.ieee80211w to optional`);
            ssidObj.encryption.ieee80211w = "optional"
          }

        }
      }

      if (network?.ieee80211k?.["neighbor-reports"]?.enable) {
        this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting ieee80211k to ${JSON.stringify(network.ieee80211k)}`);
        ssidObj["ieee80211k"] = network.ieee80211k;
      }

      this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting enable-rrm-sticky-steer to ${network.stickySteer}`);
      ssidObj["enable-rrm-sticky-steer"] = network.stickySteer

      this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting name to ${network.name}`);
      ssidObj.name = network.name;
      this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting cloud-id to ${network.networkId}`);
      ssidObj["cloud-id"] = network.networkId;

      ssidObj = this.clientIsolationBuilder(ssidObj, network.clientIsolation, logPrefix);
      if (network.clientIsolation == 'NETWORK' && network.allowedMacs?.length > 0) {
        let macArr = [] as any;
        macArr = network.allowedMacs?.map((obj: any) => {
          const mac = obj?.mac;
          return mac?.includes(':') ? mac : mac.match(/.{2}/g)?.join(':');
        });
        this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting isolate-network-allowed-list to ${JSON.stringify(macArr)}`);
        ssidObj["isolate-network-allowed-list"] = [...new Set(macArr)];
      }

      if (network.networkTypeId != 2) {
        if (network.roaming) {
          this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting roaming to ${JSON.stringify(network.roaming)}`);
          ssidObj.roaming["domain-identifier"] = network.domainIdentifier

          if (network.networkTypeId == 3 || network.networkTypeId == 4 || network.networkTypeId == 5) {
            this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting roaming.generate-psk to false`);
            ssidObj.roaming["generate-psk"] = false;
            if (network.networkTypeId == 3 || network.networkTypeId == 4 || network.networkTypeId == 5) {
              this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting roaming.pmk-r1-push to true`);
              ssidObj.roaming["pmk-r1-push"] = true;
              this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting roaming.key-aes-256 to ${network.roamingOKC}`);
              ssidObj.roaming["key-aes-256"] = network.roamingOKC;
            }
          }
        } else {
          this.infoWithPrefix(logPrefix, `createBaseNetworkObject: removing roaming`);
          delete ssidObj.roaming;
        }

        if (network.hasOwnProperty("reKey")) {
          this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting encryption.wpa-group-rekey to ${network.reKey}`);
          ssidObj.encryption["wpa-group-rekey"] = network.reKey;
        }
      }

      if (network.clientIdleTimeout) {
        this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting max-inactivity to ${network.clientIdleTimeout}`);
        ssidObj["max-inactivity"] = network.clientIdleTimeout;
      }

      this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting hidden-ssid to ${network.hidden}`);
      ssidObj["hidden-ssid"] = network.hidden;

      if (network.wifiBands) {
        this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting wifi-bands to ${network.wifiBands}`);
        ssidObj["wifi-bands"] = network.wifiBands;
      }

      if (network.upStream && network.downStream) {
        const rate = {
          "rate-limit": {
            "ingress-rate": network.upStream,
            "egress-rate": network.downStream,
          }
        };

        ssidObj = Object.assign(ssidObj, rate);
      }

      if (network.networkTypeId == 3 || network.networkTypeId == 4 || network.networkTypeId == 6 || (network.aaaMacAuth && (network.networkTypeId == 2 || network.networkTypeId == 1))) {

        delete ssidObj?.radius?.accounting;

        if ((network.aaaMacAuth && (network.networkTypeId == 2 || network.networkTypeId == 1))) {
          ssidObj.radius ??= {
            authentication: {},
            // accounting: {}
          }
          this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting radius.authentication.mac-filter to true`);
          ssidObj.radius.authentication["mac-filter"] = true;
        }

        this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting radius.authentication.host to ${network.radius}`);
        ssidObj.radius.authentication.host = network.radius;
        this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting radius.authentication.port to ${network.AuthPort}`);
        ssidObj.radius.authentication.port = network.AuthPort;
        ssidObj.radius.authentication.secret = network.secret;

        if (network.AccPort) {
          ssidObj.radius.accounting ??= {};
          ssidObj.radius.accounting.host = network.radius;
          ssidObj.radius.accounting.port = network.AccPort;
          ssidObj.radius.accounting.secret = network.secret;
        }

        if ('nas_identifier' in network) {
          this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting radius.nas-identifier to ${network.nas_identifier}`);
          ssidObj.radius['nas-identifier'] = network.nas_identifier
        }

        if (network.enable_COA) {
          ssidObj.radius['dynamic-authorization'] = {}
          ssidObj.radius['dynamic-authorization'].host = network.COA_host;
          ssidObj.radius['dynamic-authorization'].port = network.COA_port;
          ssidObj.radius['dynamic-authorization'].secret = network.COA_secret;
        }

        if (network.radSec) {
          ssidObj.radius.authentication.host = radSecStaticConfiguration.host;
          ssidObj.radius.authentication.port = radSecStaticConfiguration.authenticationPort;
          ssidObj.radius.authentication.secret = radSecStaticConfiguration.secret;
          ssidObj.radius.accounting ??= {};
          ssidObj.radius.accounting.host = radSecStaticConfiguration.host;
          ssidObj.radius.accounting.port = radSecStaticConfiguration.accountingPort;
          ssidObj.radius.accounting.secret = radSecStaticConfiguration.secret;
        }

        if (network.interval && ssidObj?.radius?.accounting?.port) {
          this.infoWithPrefix(logPrefix, `createBaseNetworkObject: setting radius.accounting.interval to ${network.interval}`);
          ssidObj.radius.accounting.interval = network.interval
        }

        delete network.radSec;
      }

      // ========================================
      // PASSPOINT CONFIGURATION (network.networkTypeId == 6)
      // ========================================
      if (network.networkTypeId == 6) {
        this.infoWithPrefix(logPrefix, `createBaseNetworkObject: Building Passpoint configuration`);

        // Extract Passpoint config (support both v1 and v2 formats)
        const pp = network.passpoint || network?.wireless?.passpoint;

        if (pp?.enable) {
          // Merge advanced JSON into base config before building pass-point object
          const identId = 'unknown';
          const normalizedAdv = pp.advanced ? normalizePasspointKeys(pp.advanced) : undefined;
          const mergedPP = normalizedAdv
            ? this.configUtil.applyConfigPatch(identId, pp, normalizedAdv)
            : pp;

          this.infoWithPrefix(logPrefix, `createBaseNetworkObject: merged Passpoint config: ${JSON.stringify(mergedPP)}`);

          // Initialize pass-point object with REQUIRED fields
          ssidObj['pass-point'] = {
            'domain-name': mergedPP['domain-name'] || [],
            'friendly-name': mergedPP['friendly-name'] || [],
            'access-network-type': mergedPP['access-network-type'] ?? 0,
          };

          if (mergedPP['nai-realm']) {
            ssidObj['pass-point']['nai-realm'] = mergedPP['nai-realm'];
          }
          if (mergedPP['roaming-consortium']) {
            ssidObj['pass-point']['roaming-consortium'] = mergedPP['roaming-consortium'];
          }

          // OPTIONAL FIELDS - Only add if present to minimize config size
          const optionalFields = [
            'venue-name',
            'internet',
            'asra',
            'esr',
            'uesa',
            'venue-group',
            'venue-type',
            'anqp-3gpp-cell-net',
            'hessid',
            'connection-capability',
            'operating-class',
            'bss-load',
            'gas-address3',
            'qos-map',
            'venue-url',
            'anqp-domain',
            'osen',
            'icons',
            'tos'
          ];

          optionalFields.forEach(field => {
            if (mergedPP[field] !== undefined && mergedPP[field] !== null) {
              // Map field names to OpenWRT schema names if needed
              const mappedField = this.mapPasspointField(field);
              ssidObj['pass-point'][mappedField] = mergedPP[field];
            }
          });

          // Handle special mappings
          if (mergedPP['ipaddr-type-available'] !== undefined) {
            ssidObj['pass-point']['ipaddr-type-availability'] = mergedPP['ipaddr-type-available'];
          }

          if (mergedPP['wan-metrics']) {
            // Serialize to hostapd string format if it's an object, pass through if already a string
            const wm = mergedPP['wan-metrics'];
            ssidObj['pass-point']['wan-metrics'] = typeof wm === 'object' ? serializeWanMetrics(wm) : wm;
          }

          if (mergedPP['disable-dgaf'] !== undefined) {
            ssidObj['pass-point']['disable-dgaf'] = mergedPP['disable-dgaf'];
          }

          if (mergedPP['proxy-arp'] !== undefined) {
            ssidObj['pass-point']['proxy-arp'] = mergedPP['proxy-arp'];
          }

          if (mergedPP.auth !== undefined) {
            ssidObj['pass-point']['terms-and-conditions'] = mergedPP.auth;
          }

          this.infoWithPrefix(logPrefix, `createBaseNetworkObject: Passpoint configuration added to SSID`);
        } else {
          this.warnWithPrefix(logPrefix, `createBaseNetworkObject: Passpoint not enabled, skipping pass-point config`);
        }
      }

      this.infoWithPrefix(logPrefix, `createBaseNetworkObject: user:unknown MPSK Network SSID : ${JSON.stringify(ssidObj)}`);

      return ssidObj;

    } catch (e) {
      this.errorWithPrefix(logPrefix,
        `createBaseNetworkObject: Error while creating createBaseNetworkObject : `, e
      );
      Util.throwInternalError(e);
    }

  }

  /**
   * Maps UI/DB field names to OpenWRT uCentral schema field names
   */
  private mapPasspointField(field: string): string {
    const fieldMap: {[key: string]: string} = {
      'qos-map': 'qos-map-set',
      'anqp-domain': 'anqp-domain-id',
      'operating-class': 'hs20-operating-class',
      'hessid': 'hs20-hessid',
      'connection-capability': 'hs20-conn-capab',
      'bss-load': 'hs20-bss-load-element',
      'gas-address3': 'hs20-gas-address3'
    };

    return fieldMap[field] || field;
  }

  // V2: Build SSID object directly from v2 wireless settings
  createBaseNetworkObjectV2(ntk: any, logPrefix: string = '') {
    try {
      this.infoWithPrefix(logPrefix, `createBaseNetworkObjectV2: wireless: ${JSON.stringify(ntk)}`);

      const wireless = ntk?.wireless;
      const vlan = ntk?.general?.untaggedVlan

      let network: any = {...wireless};
      if (wireless?.aaa) {
        network = {...network, ...wireless.aaa};
      }
      network.name = wireless?.ssid;
      network.downStream = (wireless?.downRateKbps ?? 0) / 1000;
      network.upStream = (wireless?.upRateKbps ?? 0) / 1000;
      network.allowedMacs = wireless?.isolationAllowedMacs;
      network.networkTypeId = WIRELESS_NETWORK_TYPES_MAPPING[wireless.networkType];
      network.domainIdentifier = wireless?.mobilityDomain;
      network.roamingOKC = network?.roamingKey;
      network.wifiBands = ntk?.bands;
      network.vlan = vlan;
      network.networkId = ntk?.networkId;
      if (ntk?.blockClients)
        network.blockClients = ntk?.blockClients;

      return network;

    } catch (e) {
      this.errorWithPrefix(logPrefix,
        `createBaseNetworkObjectV2: Error while building v2 base SSID :`, e
      );
      Util.throwInternalError(e);
    }
  }

  createOpenAAAMACAuthNetwork(network: any, atf: boolean, timeZoneOffset: number, logPrefix: string = '') {

    try {
      this.infoWithPrefix(logPrefix, `createOpenAAAMACAuthNetwork: network: ${JSON.stringify(network)} atf: ${atf}`);

      let openAAA = JSON.parse(JSON.stringify(ssidOpenObj));

      // we don't support for MAC authentication network type.
      // if(network.blockClients){
      //   let blockConfig = JSON.parse(JSON.stringify(blockClientConfig));
      //   blockConfig["access-control-list"]["mac-address"] = network.blockClients;
      //   openAAA["access-control-list"] = blockConfig["access-control-list"]
      // }

      openAAA = this.createBaseNetworkObject(network, openAAA, atf, timeZoneOffset, logPrefix);

      this.infoWithPrefix(logPrefix, `createOpenAAAMACAuthNetwork -- user:unknown Network SSID : ${JSON.stringify(openAAA)}`);

      return openAAA;

    } catch (e) {
      this.errorWithPrefix(logPrefix,
        `createOpenAAAMACAuthNetwork: Error while creating createOpenAAAMACAuthNetwork :`,
        e
      );
      Util.throwInternalError(e);
    }

  }


  createMPSKNetwork(network: any, atf: boolean, timeZoneOffset: number, logPrefix: string = '') {

    try {
      this.infoWithPrefix(logPrefix, `createMPSKNetwork: network: ${JSON.stringify(network)} atf : ${atf}`);

      let MPSKWifi = JSON.parse(JSON.stringify(ssidMPSK));

      MPSKWifi = this.createBaseNetworkObject(network, MPSKWifi, atf, timeZoneOffset, logPrefix);

      this.infoWithPrefix(logPrefix, `createMPSKNetwork -- user:unknown MPSK Network SSID : ${JSON.stringify(MPSKWifi)}`);

      return MPSKWifi;

    } catch (e) {
      this.errorWithPrefix(logPrefix,
        `createMPSKNetwork: Error while creating createMPSKNetwork :`,
        e
      );
      Util.throwInternalError(e);
    }

  }

  async createMPSKServiceNetwork(network: any, atf: boolean, timeZoneOffset: number, logPrefix: string = '') {

    try {
      this.infoWithPrefix(logPrefix, `createMPSKServiceNetwork: network: ${JSON.stringify(network)} atf : ${atf}`);

      let MPSKServiceWifi = JSON.parse(JSON.stringify(ssidMPSKService));

      let networkData: any = await this.networkRepository.findById(network.networkId);
      this.infoWithPrefix(logPrefix, `createMPSKServiceNetwork: fetched network data for mpsk auth token: ${JSON.stringify(networkData)}`);
      let mpskAuthToken = networkData?.configuration?.wireless?.mpskAuthToken || '';

      MPSKServiceWifi = this.createBaseNetworkObject(network, MPSKServiceWifi, atf, timeZoneOffset, logPrefix, mpskAuthToken);

      this.infoWithPrefix(logPrefix, `createMPSKServiceNetwork -- user:unknown MPSK Network SSID : ${JSON.stringify(MPSKServiceWifi)}`);

      return MPSKServiceWifi;

    } catch (e) {
      this.errorWithPrefix(logPrefix,
        `createMPSKServiceNetwork: Error while creating createMPSKServiceNetwork :`,
        e
      );
      Util.throwInternalError(e);
    }

  }

  createAAANetwork(network: any, atf: boolean, timeZoneOffset: number, logPrefix: string = '') {

    try {
      this.infoWithPrefix(logPrefix, `createAAANetwork: network: ${JSON.stringify(network)} atf: ${atf}`);

      let enterPriseAAA = JSON.parse(JSON.stringify(ssidWPA2));

      enterPriseAAA = this.createBaseNetworkObject(network, enterPriseAAA, atf, timeZoneOffset, logPrefix);

      this.infoWithPrefix(logPrefix, `createAAANetwork -- user:unknown Enterprise Network SSID : ${JSON.stringify(enterPriseAAA)}`);

      return enterPriseAAA;

    } catch (e) {
      this.errorWithPrefix(logPrefix,
        `createAAANetwork: Error while creating createAAANetwork :`,
        e
      );
      Util.throwInternalError(e);
    }

  }

  createSecureNetwork(network: any, atf: boolean, timeZoneOffset: number, logPrefix: string = '') {

    try {
      this.infoWithPrefix(logPrefix, `createSecureNetwork: network: ${JSON.stringify(network)} atf: ${atf}`);

      let secureWifi = JSON.parse(JSON.stringify(ssidPskObj));

      secureWifi = this.createBaseNetworkObject(network, secureWifi, atf, timeZoneOffset, logPrefix);

      this.infoWithPrefix(logPrefix, `createSecureNetwork -- user:unknown Passphrase Network SSID : ${JSON.stringify(secureWifi)}`);

      return secureWifi;

    } catch (e) {
      this.errorWithPrefix(logPrefix,
        `createSecureNetwork: Error while creating createSecureNetwork :`,
        e
      );
      Util.throwInternalError(e);
    }

  }

  createOpenNetwork(network: any, atf: boolean, timeZoneOffset: number, logPrefix: string = '') {

    try {
      this.infoWithPrefix(logPrefix, `createOpenNetwork: network: ${JSON.stringify(network)} atf: ${atf}`);

      let openWifiName = JSON.parse(JSON.stringify(ssidOpenObj));

      openWifiName = this.createBaseNetworkObject(network, openWifiName, atf, timeZoneOffset, logPrefix);

      this.infoWithPrefix(logPrefix, `createOpenNetwork -- user:unknown Open Network SSID : ${JSON.stringify(openWifiName)}`);

      return openWifiName;

    } catch (e) {
      this.errorWithPrefix(logPrefix,
        `createOpenNetwork: Error while creating createOpenNetwork :`,
        e
      );
      Util.throwInternalError(e);
    }
  }


  createPasspointNetwork(network: any, atf: boolean, timeZoneOffset: number, logPrefix: string = '') {

    try {
      this.infoWithPrefix(logPrefix, `createPasspointNetwork: network: ${JSON.stringify(network)} atf: ${atf}`);

      let passpointSSID = JSON.parse(JSON.stringify(ssidWPA2));

      passpointSSID = this.createBaseNetworkObject(network, passpointSSID, atf, timeZoneOffset, logPrefix);

      this.infoWithPrefix(logPrefix, `createPasspointNetwork -- user:unknown Passpoint Network SSID : ${JSON.stringify(passpointSSID)}`);

      return passpointSSID;

    } catch (e) {
      this.errorWithPrefix(logPrefix,
        `createPasspointNetwork: Error while creating createPasspointNetwork :`,
        e
      );
      Util.throwInternalError(e);
    }

  }

  async createSSID(network: any, atf: boolean, timeZoneOffset: number, logPrefix: string = '') {

    try {
      this.infoWithPrefix(logPrefix, `createSSID: network: ${JSON.stringify(network)} atf:${atf}`);

      if ((!!network) && (!!network.networkTypeId || !!network?.wireless?.networkType)) {
        if (network.networkTypeId == 4 || network?.wireless?.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.ENTERPRISE_AAA) {
          return this.createAAANetwork(network, atf, timeZoneOffset, logPrefix);
        } else if (network.networkTypeId == 3 || network?.wireless?.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.MPSK_AAA) {
          return this.createMPSKNetwork(network, atf, timeZoneOffset, logPrefix);
        } else if (network.networkTypeId == 1 || network?.wireless?.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.PASSPHRASE) {
          return this.createSecureNetwork(network, atf, timeZoneOffset, logPrefix);
        } else if ((network.networkTypeId == 2 || network?.wireless?.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.PUBLIC) && (network?.aaaMacAuth || network?.wireless?.aaaMacAuth)) {
          return this.createOpenAAAMACAuthNetwork(network, atf, timeZoneOffset, logPrefix);
        } else if (network.networkTypeId == 2 || network?.wireless?.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.PUBLIC) {
          return this.createOpenNetwork(network, atf, timeZoneOffset, logPrefix)
        } else if (network.networkTypeId == 5 || network?.wireless?.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.MPSK_SERVICE) {
          return await this.createMPSKServiceNetwork(network, atf, timeZoneOffset, logPrefix)
        } else if (network.networkTypeId == 6 || network?.wireless?.networkType == WIRELESS_NETWORK_TYPES_NAME_MAPPING.PASSPOINT) {
          return this.createPasspointNetwork(network, atf, timeZoneOffset, logPrefix);
        }
      }

    } catch (e) {
      this.errorWithPrefix(logPrefix,
        `createSSID: Error while creating createSSID :`, e
      );
      Util.throwInternalError(e);
    }

  }

  async createVlanSSID(network: any, atf: boolean, timeZoneOffset: number, isMgmtVlan: boolean = false, logPrefix: string = '') {

    try {
      this.infoWithPrefix(logPrefix, `createVlanSSID: network: ${JSON.stringify(network)} atf:${atf} isMgmtVlan:${isMgmtVlan}`);




      let localWanInterface = isMgmtVlan ? JSON.parse(JSON.stringify(wanMgmtObj)) : JSON.parse(JSON.stringify(wanVlanObj));
      localWanInterface.ssids = [];
      localWanInterface.name = "WANv" + network.vlan.toString();
      localWanInterface.vlan = {
        "id": network.vlan,
      }

      localWanInterface.ssids = await Promise.all(network.ssids.map(async (subs: any) => {

        return await this.createSSID(subs, atf, timeZoneOffset, logPrefix);
      }));

      if(localWanInterface.ssids.length == 0){
        delete localWanInterface.ssids;
      }

      this.infoWithPrefix(logPrefix, `createVlanSSID -- user:unknown Vlan Interface : ${JSON.stringify(localWanInterface)}`);
      return localWanInterface;

    } catch (e) {
      this.errorWithPrefix(logPrefix,
        `createVlanSSID: Error while creating createVlanSSID : `,
        e
      );
      Util.throwInternalError(e);
    }

  }

  async generateNonVlanNetworks(networks: any, atf: boolean, timeZoneOffset: number, mgmtVlan: any, logPrefix: string = '') {

    try {
      this.infoWithPrefix(logPrefix, `generateNonVlanNetworks: network: ${JSON.stringify(networks)} atf: ${atf}`);

      var defaultWAN = mgmtVlan ?  JSON.parse(JSON.stringify(wanWithoutIpv4Obj)) : JSON.parse(JSON.stringify(wanObj));
      defaultWAN.ssids = await Promise.all(networks.map(async (net: any) => {
        return await this.createSSID(net, atf, timeZoneOffset, logPrefix);
      }));
      defaultWAN.ssids = defaultWAN.ssids.filter((ssid: any) => ssid);

      this.infoWithPrefix(logPrefix, `generateNonVlanNetworks -- user:unknown Non Vlan Interface : ${JSON.stringify(defaultWAN)}`);
      return defaultWAN;

    } catch (e) {
      this.errorWithPrefix(logPrefix,
        `generateNonVlanNetworks: Error while creating generateNonVlanNetworks : `, e
      );
      Util.throwInternalError(e);
    }


  }

  async createInterfaces(network: any, atf: boolean, venueData: any, infraData?: any, logPrefix: string = '') {

    try {
      this.infoWithPrefix(logPrefix, `createInterfaces: network: ${JSON.stringify(network)} atf: ${atf}`);

      let timeZoneOffset = venueData?.timeZone ? moment().tz(venueData.timeZone).utcOffset() : 0;
      var networkInterface = [] as any;

      // Query AP Uplink network for the site to get mgmtVlan
      let mgmtVlanId = 0;
      let mgmtVlanPresent = false;

      if (venueData?.siteId && venueData?.vstack) {
        const apUplinkNetwork:any = await this.networkRepository.findOne({
          where: {
            siteId: venueData?.siteId,
            networkServiceType: 'AP_UPLINK',
            isActive: true
          }
        });

        if (apUplinkNetwork?.configuration?.general?.mgmtVlan) {
          mgmtVlanId = apUplinkNetwork.configuration.general.mgmtVlan;
          this.infoWithPrefix(logPrefix, `createInterfaces: Found mgmtVlan ${mgmtVlanId} for siteId ${venueData?.siteId}`);
        }
      }

      // Handle non-VLAN networks (default WAN). When mgmtVlan is set we still emit a default WAN
      // so the AP has a priority-2 fallback management interface alongside the priority-1 mgmt VLAN.
      if (network.nonVlanNetworks.length) {
        networkInterface.push(await this.generateNonVlanNetworks(network.nonVlanNetworks, atf, timeZoneOffset, mgmtVlanId, logPrefix));
      } else {
        let defaultWAN = mgmtVlanId ? JSON.parse(JSON.stringify(wanWithoutIpv4Obj)) : JSON.parse(JSON.stringify(wanObj));
        networkInterface.push(defaultWAN);
      }

      if (network.vlanNetworks.length) {

        let wanInterface = await Promise.all(network.vlanNetworks.map(async (vlanNet: any) => {
          // Check if this VLAN is the management VLAN
          const isMgmtVlan:any = mgmtVlanId && (vlanNet.vlan === mgmtVlanId);
          if(vlanNet.vlan === mgmtVlanId) mgmtVlanPresent = true;
          return await this.createVlanSSID(vlanNet, atf, timeZoneOffset, isMgmtVlan, logPrefix);
        }));

        networkInterface.push(...wanInterface);

      }

      // Always emit the priority-1 mgmt VLAN interface when mgmtVlan is configured but no VLAN network carries it
      if (mgmtVlanId && !mgmtVlanPresent) {
        this.infoWithPrefix(logPrefix, `createInterfaces: Management VLAN ${mgmtVlanId} is not present in the provided VLAN networks. Adding default management VLAN interface.`);
        const defaultMgmtVlanInterface = await this.createVlanSSID({vlan: mgmtVlanId, ssids: []}, atf, timeZoneOffset, true, logPrefix);
        networkInterface.push(defaultMgmtVlanInterface);
      }

      return networkInterface;

    } catch (e) {
      this.errorWithPrefix(logPrefix,
        `createInterfaces: Error while creating createInterfaces : `, e
      );
      Util.throwInternalError(e);
    }
  }

  adjustScheduleByTimezone(schedule: any, timezoneOffsetMinutes: number, logPrefix: string = '') {
    try {
      this.infoWithPrefix(logPrefix, `adjustScheduleByTimezone: schedule: ${JSON.stringify(schedule)} timezoneOffsetMinutes: ${timezoneOffsetMinutes}`);
      const weekdays = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];

      const dayToIntervals = new Map(weekdays.map(day => [day, [] as any]));

      for (const {day, intervals} of schedule) {
        const baseDayIndex = weekdays.indexOf(day);

        for (const item of intervals) {
          const key = item?.action;
          const value = item?.time;

          // Convert time string to Date and adjust
          if (key && value) {
            const [hours, minutes] = value?.split(":")?.map(Number);
            const date = new Date(Date.UTC(2000, 0, 2, hours, minutes));

            date.setUTCMinutes(date.getUTCMinutes() - timezoneOffsetMinutes);

            const newTime = `${String(date.getUTCHours())?.padStart(2, '0')}:${String(date.getUTCMinutes())?.padStart(2, '0')}Z`;
            const dayOffset = date.getUTCDate() - 2;
            const newDayIndex = (baseDayIndex + dayOffset + 7) % 7;
            const newDay = weekdays[newDayIndex];

            // Push updated item to new day's intervals
            dayToIntervals.get(newDay)?.push({action: key, time: newTime});
          }
        }
      }

      this.infoWithPrefix(logPrefix, `adjustScheduleByTimezone: dayToIntervals: ${JSON.stringify(dayToIntervals)}`);

      // Convert Map to array of objects
      return weekdays.map(day => ({
        day,
        intervals: dayToIntervals.get(day)
      }));
    } catch (e) {
      this.errorWithPrefix(logPrefix,
        `adjustScheduleByTimezone: Error while creating adjustScheduleByTimezone : `, e
      );
      Util.throwInternalError(e);
    }
  }

  /**
   * Dynamically generates autoVlan for built-in networks (Fabric or AP Uplink)
   * by aggregating VLANs from all non-built-in networks in the organization
   * @param orgId - Organization ID
   * @param networkServiceType - The built-in network type (FABRIC or AP_UPLINK)
   * @param identityId - User identity for logging
   * @param logPrefix - Logging prefix
   * @returns Array of VLAN ranges for the autoVlan field
   */
  async generateAutoVlanForBuiltIn(
    orgId: number,
    networkServiceType: string,
    identityId: string = "unknown",
    logPrefix: string = ''
  ): Promise<Array<{start: number, end: number}>> {
    const prefix = `generateAutoVlanForBuiltIn: [${identityId}] [orgId:${orgId}] [${networkServiceType}]`;
    try {
      this.infoWithPrefix(logPrefix, `${prefix} started`);

      // Determine which checkbox to check based on network service type
      const isFabric = networkServiceType === 'FABRIC';
      const isAPUplink = networkServiceType === 'AP_UPLINK';

      if (!isFabric && !isAPUplink) {
        this.debugWithPrefix(logPrefix, `${prefix} not a built-in network type, returning empty`);
        return [];
      }

      // Fetch all non-built-in active networks scoped to the site (if provided) or org
      const whereFilter: any = {orgId: orgId, isActive: true, builtIn: false};

      const allNetworks = await this.networkRepository.find({
        where: whereFilter
      });

      this.debugWithPrefix(logPrefix, `${prefix} found ${allNetworks.length} non-built-in networks`);

      const vlanSet = new Set<number>();

      // Process each network to extract VLANs based on checkboxes
      allNetworks.forEach((network: any) => {
        const applyToFabric = network.configuration?.general?.applyToFabric === true;
        const applyToAPUplink = network.configuration?.general?.applyToAPUplink === true;

        // Check if this network applies to the current built-in type
        const shouldInclude = (isFabric && applyToFabric) || (isAPUplink && applyToAPUplink);

        if (!shouldInclude) {
          return; // Skip if this network doesn't apply to current built-in type
        }

        const taggedVlan = network.configuration?.general?.taggedVlan || [];
        const untaggedVlan = network.configuration?.general?.untaggedVlan;

        // Expand taggedVlan ranges into individual VLAN IDs
        taggedVlan.forEach((range: any) => {
          if (range?.start != null && range?.end != null) {
            const start = Number(range.start);
            const end = Number(range.end);

            if (Number.isInteger(start) && Number.isInteger(end) && start >= 1 && end <= 4096 && start <= end) {
              for (let vlan = start; vlan <= end; vlan++) {
                vlanSet.add(vlan);
              }
            }
          }
        });

        // Add untaggedVlan if it exists and is valid
        if (untaggedVlan != null && Number.isInteger(untaggedVlan) && untaggedVlan >= 1 && untaggedVlan <= 4096) {
          vlanSet.add(untaggedVlan);
        }
      });

      this.debugWithPrefix(logPrefix, `${prefix} collected ${vlanSet.size} unique VLANs`);

      // Optimize VLANs into ranges
      const optimizedRanges = this.optimizeVlanRanges(vlanSet);

      this.infoWithPrefix(logPrefix, `${prefix} generated ${optimizedRanges.length} VLAN ranges`);

      return optimizedRanges;

    } catch (err) {
      this.errorWithPrefix(logPrefix, `${prefix} error: ${JSON.stringify(err)}`);
      throw err;
    }
  }

  /**
   * Optimizes a set of VLAN IDs into consolidated range objects
   * @param vlanIds - Set of VLAN IDs to optimize
   * @returns Array of range objects with start and end
   */
  private optimizeVlanRanges(vlanIds: Set<number>): Array<{start: number, end: number}> {
    if (vlanIds.size === 0) return [];

    const sortedVlans = Array.from(vlanIds).sort((a, b) => a - b);
    const ranges: Array<{start: number, end: number}> = [];

    let rangeStart = sortedVlans[0];
    let rangeEnd = sortedVlans[0];

    for (let i = 1; i < sortedVlans.length; i++) {
      if (sortedVlans[i] === rangeEnd + 1) {
        // Consecutive VLAN, extend the range
        rangeEnd = sortedVlans[i];
      } else {
        // Gap found, save current range and start new one
        ranges.push({start: rangeStart, end: rangeEnd});
        rangeStart = sortedVlans[i];
        rangeEnd = sortedVlans[i];
      }
    }

    // Push the last range
    ranges.push({start: rangeStart, end: rangeEnd});

    return ranges;
  }

  async deleteBuiltInNetworks(siteId: any, orgId: number, identityId: string = "unknown", logPrefix: string = '', options?: any) {
    const prefix = `deleteBuiltInNetworks: [${identityId}] [orgId:${orgId}] [siteId:${siteId}]`;
    try {
      this.info(logPrefix, `${prefix} started`);

      const count = await this.networkRepository.updateAll(
        {isActive: false, updatedAt: new Date().toISOString()},
        {siteId: siteId, orgId: orgId, builtIn: true, isActive: true},
        options
      );

      this.info(logPrefix, `${prefix} deactivated ${count.count} built-in network(s)`);
      this.info(logPrefix, `${prefix} done`);
    } catch (e) {
      this.error(logPrefix, `${prefix} Error `, e);
      throw e;
    }
  }

  async createBuiltInNetworks(siteId: number, orgId: number, identityId: string = "unknown", logPrefix: string = '', options?: any) {
    const prefix = `createBuiltInNetworks: [${identityId}] [orgId:${orgId}]`;
    try {
      this.info(logPrefix, `${prefix} started`);

      this.info(logPrefix, `${prefix} setting Fabric Network`);
      let fabricNetwork: any = {
        orgId: orgId,
        siteId: siteId,
        networkName: 'Fabric Network',
        description: 'Built-in Fabric Network',
        networkServiceType: "FABRIC",
        configuration: JSON.parse(JSON.stringify(FABRIC_NETWORK_CONFIGURATION)),
        color: Util.getRandomColor(),
        builtIn: true,
        isActive: true,
        createdAt: new Date(),
        updatedAt: new Date()
      };
      this.info(logPrefix, `${prefix} fabricNetwork: ${JSON.stringify(fabricNetwork)}`);

      this.info(logPrefix, `${prefix} setting AP Uplink Network`);

      let apUplinkNetwork: any = {
        orgId: orgId,
        siteId: siteId,
        networkName: 'AP Uplink Network',
        description: 'Built-in AP Uplink Network',
        networkServiceType: "AP_UPLINK",
        configuration: JSON.parse(JSON.stringify(AP_UPLINK_NETWORK_CONFIGURATION)),
        color: Util.getRandomColor(),
        builtIn: true,
        isActive: true,
        createdAt: new Date(),
        updatedAt: new Date()
      };
      this.info(logPrefix, `${prefix} apUplinkNetwork: ${JSON.stringify(apUplinkNetwork)}`);

      this.info(logPrefix, `${prefix} creating built-in networks in DB`);
      await this.networkRepository.createAll([fabricNetwork, apUplinkNetwork], options);
      this.info(logPrefix, `${prefix} done`);
    } catch (e) {
      this.error(logPrefix, `${prefix} Error `, e);
      throw e;
    }
  }

}
