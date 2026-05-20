import {BindingScope, injectable} from '@loopback/core';
import {BaseSelector} from '../utility';

@injectable({scope: BindingScope.SINGLETON})
export class ProfileFieldSelector extends BaseSelector {
  ProfileDefaultFields: Set<string> = new Set([
    'profile_id',
    'profile_name',
    'profile_configuration',
    'org_id',
    'default_profile',
    'apply_to_org',
  ]);

  ProfileViewFieldsDesc: any = {
    'profile_id': 'prof.profile_id',
    'profile_name': 'prof.profile_name',
    'description': 'prof.description',
    'profile_type_id': 'prof.profile_type_id',
    'profile_configuration': 'prof.profile_configuration',
    'org_id': 'prof.org_id',
    'org_name': 'org_cte.org_name',
    'default_profile': 'prof.default_profile',
    'apply_to_org': 'prof.apply_to_org',
    'infra_count': 'count(distinct infra_cte.infra_item_id)::integer as infra_count',
    'venue_count': 'count(distinct venue_cte.venue_id)::integer as venue_count',
    'venue_names': `jsonb_agg(distinct  jsonb_build_object('venueName', name, 'venueType', CASE WHEN parent_venue_id IS NULL THEN 1 ELSE 2 END ) ) as venue_names`
  };


  ProfileSelectFieldsDesc: object = {
    'profile_id': 'profile_id as "profileId"',
    'venue_id': 'venue_id as "venueId"',
    'org_id': 'org_id as "orgId"',
    'profile_name': 'profile_name as "profileName"',
    'profile_type_id': 'profile_type_id as "profileTypeId"',
    'default_profile': 'default_profile as "defaultProfile"',
    'apply_to_org': 'apply_to_org as "applyToOrg"',
    'profile_configuration': 'profile_configuration as "profileConfiguration"',
    'venue_count': 'venue_count as "venueCount"',
    'infra_count': 'infra_count as "infraCount"',
    'org_name': 'org_name as "orgName"',
    'venue_names': 'venue_names as "venueNames"',
  }
  ProfileColumnDesc: any = {
    'Description': ['description'],
    'Organization': ['org_name'],
    'Type': ['profile_type_id'],
    'Infrastructure': ['infra_count'],
    'Venue': ['venue_count', 'venue_names'],
  };

  ProfileSortDesc: {[attribute: string]: string[]} = (() => {
    const key_value = {
      'profileId': ['prof.profile_id'],
      'profileName': ['lower(prof.profile_name)'],
      'description': ['lower(prof.description)'],
      'profileTypeId': ['prof.profile_type_id'],
      'infraCount': ['infra_count'],
      'venueCount': ['venue_count']
    }
    return new Proxy(key_value, {
      get: function (obj: {[attribute: string]: string[]}, prop: string) {
        return obj.hasOwnProperty(prop) ? obj[prop] : key_value['profileName'];
      }
    });
  })();

    profileTypeFilter(profileType: number[] | string): string {
        const _profileType = Array.isArray(profileType) ? profileType : Util.toArray(profileType);
        if (!_profileType?.length) {
        return '';
        }
        return `prof.profile_type_id in(${Util.sanitizeNumericArray(_profileType).join(',')})`
    }
    defaultProfileFilter(defaultProfile: boolean): string {
        if (!defaultProfile) {
        return '';
        }
        return `prof.default_profile = true`;
    }

  profileSearchFilter(search: string, columns: string[]): string {
    if (!search) return '';

    const searchConditions = [];
    if (columns.includes('Type')) {
      var profileTypes = []
      if (search.includes("ap") && search.length <= 2) {
        profileTypes.push(1)
      }
      if (search.includes("rf") && search.length <= 2) {
        profileTypes.push(2)
      }
      if (search.includes("switch") && search.length <= 6) {
        profileTypes.push(3)
      }

      if (profileTypes.length > 0) {
        searchConditions.push(`prof.profile_type_id in (${Util.sanitizeNumericArray(profileTypes).join(',')})`);
      }
    }
    const escapedSearch = Util.escapeSqlLike(search);
    searchConditions.push(`prof.profile_name ilike '%${escapedSearch}%'`);
    if (columns.includes('Description')) {
      searchConditions.push(`prof.description ilike '%${escapedSearch}%'`);
    }
    if (columns.includes('Organization')) {
      searchConditions.push(`org_cte.org_name ilike '%${escapedSearch}%'`);
    }
    return searchConditions.length ? `(${searchConditions.join(' or ')})` : '';
  }
}
