import {BindingScope, injectable} from '@loopback/core';
import {DataSource} from '@loopback/repository';
import {inject} from '@loopback/context';
import {ProfileFieldSelector} from './profile-field-selector';

@injectable({scope: BindingScope.SINGLETON})
export class ProfileFlatGrid {
  constructor(
    @inject('datasources.db') private dataSource: DataSource,
    @inject('services.profile-field-selector') private profileFieldSelector: ProfileFieldSelector,
  ) { }

  async getProfiles(params: any) {
    let {orgId, orglist, search, offset, limit, order, orderBy, profileType, columns,defaultProfile} = params

    let heavyColumns: string[] = [];
    if (!['infraCount', 'venueCount'].includes(orderBy)) {
      if (columns.includes('Infrastructure')) {
        heavyColumns.push('Infrastructure');
        // const index = columns.indexOf('Infrastructure');
        // if (index > -1) {
        //   columns.splice(index, 1);
        // }
      }
      if (columns.includes('Venue')) {
        heavyColumns.push('Venue');
        // const index = columns.indexOf('Venue');
        // if (index > -1) {
        //   columns.splice(index, 1);
        // }
      }
    }
    //console.log(heavyColumns);
    const viewProfileJoinList: Set<string> = new Set(['join org_cte on (org_cte.org_id = prof.org_id and prof.is_active = true)']);
    const viewProfileHeavyTaskJoinList: Set<string> = new Set();
    let groupBySelectedProfile: boolean = false;
    const viewProfileFields: Set<string> = new Set(this.profileFieldSelector.ProfileDefaultFields);
    const viewProfileFieldsDesc = this.profileFieldSelector.ProfileViewFieldsDesc;

    const viewProfileHeavyTaskFields: Set<string> = new Set();
    const selectProfileFields: Set<string> = new Set([...viewProfileFields]);
    const selectProfileFieldsDesc = this.profileFieldSelector.ProfileSelectFieldsDesc;
    const viewProfileFilter: Set<string> = new Set<string>();

    columns.reduce((acc: string[], column: string) => {
      const columnMapping = this.profileFieldSelector.ProfileColumnDesc[column];
      if (['Infrastructure', 'Venue'].includes(column)) {
        columnMapping.forEach(selectProfileFields.add, selectProfileFields);
        if(heavyColumns.length)
          columnMapping.forEach(viewProfileHeavyTaskFields.add, viewProfileHeavyTaskFields);
        return acc;
      }
      if (columnMapping) {
        return acc.concat(columnMapping);
      }
      return acc;
    }, []).forEach(viewProfileFields.add, viewProfileFields);


    const safeOrder = ['ASC', 'DESC'].includes(order?.toUpperCase()) ? order.toUpperCase() : 'DESC';
    const orderProfileQuery = this.profileFieldSelector.ProfileSortDesc[orderBy]
      .map((field: string) => `${field} ${safeOrder}`).join(', ');
    var offsetLimitQuery = `offset ${Util.sanitizeNumber(offset)} limit ${Util.sanitizeNumber(limit)}`;

    [
      this.profileFieldSelector.defaultProfileFilter(defaultProfile),
      this.profileFieldSelector.profileTypeFilter(profileType),
      this.profileFieldSelector.profileSearchFilter(search, columns),
    ].forEach(viewProfileFilter.add, viewProfileFilter);

    viewProfileFilter.delete('');
    if ((columns.includes('Venue') || columns.includes('Infrastructure')) && !heavyColumns.length) {
      groupBySelectedProfile = true;
    }
    const orgCTE: string = (() => {
      if (columns.includes('Organization'))
        return `org_cte as (select org_id, org_type_id, display_name as org_name from "Organization" where is_active = true and org_id in(${Util.sanitizeNumericArray(orglist).join(',')}) and org_type_id = ${CONSTANT.LEVEL_TYPE.BUSINESS.ID})`;
      return `org_cte as (select unnest(Array[${Util.sanitizeNumericArray(orglist).join(',')}]) as org_id)`
    })();
    const infraCTE: string = (() => {
      if (columns.includes('Infrastructure')) {
        const infraJoin = 'left join infra_cte on (infra_cte.org_id = prof.org_id and (prof.profile_id = infra_cte.ap_profile_id or prof.profile_id = infra_cte.rf_profile_id or prof.profile_id = infra_cte.switch_profile_id))'
        if (heavyColumns.includes('Infrastructure')) {
          viewProfileHeavyTaskJoinList.add(infraJoin);
        }else
          viewProfileJoinList.add(infraJoin);
        return `infra_cte as (select infra_item_id, org_id, ap_profile_id, rf_profile_id, switch_profile_id from "Infrastructure" where is_active = true)`
      }
      return ''
    })();

    const venueCTE: string = (() => {
      if (columns.includes('Venue')) {
        const venueJoin = 'left join venue_cte on (venue_cte.org_id = prof.org_id and (prof.profile_id = venue_cte.ap_profile_id or prof.profile_id = venue_cte.rf_profile_id or prof.profile_id = venue_cte.switch_profile_id))'
        if (heavyColumns.includes('Venue')) {
          viewProfileHeavyTaskJoinList.add(venueJoin);
        }else
          viewProfileJoinList.add(venueJoin);
        return `venue_cte as (select venue_id, org_id, name, parent_venue_id, ap_profile_id, rf_profile_id, switch_profile_id from "Venue" where is_active = true)`
      }
      return ''
    })();


    let useGroupByFields = '';
    if (columns.includes('Organization')) {
      useGroupByFields += ',org_name';
    }
    if (columns.includes('Type')) {
      useGroupByFields += ',profile_type_id';
    }


    const cteList = [orgCTE, infraCTE, venueCTE];
    viewProfileFields.forEach(selectProfileFields.add, selectProfileFields);
    const viewProfileFieldsArr: string[] = this.profileFieldSelector.buildFields(selectProfileFields, viewProfileFieldsDesc, viewProfileHeavyTaskFields)
    const selectProfileFieldsArr: string[] = this.profileFieldSelector.buildFields(selectProfileFields, selectProfileFieldsDesc)

	cteList.push(
		`prof_result as (select ${viewProfileFieldsArr.join(', ')} from "Profile" prof
                    ${Array.from(viewProfileJoinList).join(' \n')}
                    ${viewProfileFilter.size ? `where ${Array.from(viewProfileFilter).join(' and ')}` : ''}
                    ${groupBySelectedProfile ? `group by prof.profile_id ${useGroupByFields}` : ''}
                    order by ${orderProfileQuery} nulls last
                    ${offsetLimitQuery})
        `
	)

	let finalJoinWithHeavyTask = '';
	if(viewProfileHeavyTaskFields.size){
		const viewProfileHeavyTaskFieldsArr: string[] = this.profileFieldSelector.buildFields(viewProfileHeavyTaskFields, viewProfileFieldsDesc)
		cteList.push(
			`withheavy_cte as (select profile_id as _profile_id, ${viewProfileHeavyTaskFieldsArr.join(', ')} from prof_result prof
			 ${Array.from(viewProfileHeavyTaskJoinList).join(' \n')}
			 group by prof.profile_id)

			`
		)
		finalJoinWithHeavyTask = 'join withheavy_cte on prof_result.profile_id = withheavy_cte._profile_id'
	}
    const mainQuery = `with
                ${cteList.filter((it: string) => it).join(', \n')}
                    select ${selectProfileFieldsArr.join(', ')} from prof_result
					${finalJoinWithHeavyTask}
                `
    const res = await this.dataSource.execute(mainQuery);
	if(columns.includes('Venue')){
		return res.map((it: {venueNames: {venueName: string, venueType: 1 | 2}[]}) => {
			it['venueNames'] = !it.venueNames[0].venueName ? [] : it.venueNames;
		return it;
		})
	}
	return res;
  }

  async getVenueProfiles(params: any) {
    let {search, offset, limit, order, orderBy, profileType, columns, venueId} = params;

    const viewProfileJoinList: Set<string> = new Set(['where prof.is_active = true']);
    let groupBySelectedProfile: boolean = false;
    const viewProfileFields: Set<string> = new Set(this.profileFieldSelector.ProfileDefaultFields);
    const viewProfileFieldsDesc = this.profileFieldSelector.ProfileViewFieldsDesc;

    const selectProfileFields: Set<string> = new Set([...viewProfileFields]);
    const selectProfileFieldsDesc = this.profileFieldSelector.ProfileSelectFieldsDesc;
    const viewProfileFilter: Set<string> = new Set<string>();

    columns.reduce((acc: string[], column: string) => {
      const columnMapping = this.profileFieldSelector.ProfileColumnDesc[column];
      if (['Infrastructure', 'Venue'].includes(column)) {
        columnMapping.forEach(selectProfileFields.add, selectProfileFields);
        return acc;
      }
      if (columnMapping) {
        return acc.concat(columnMapping);
      }
      return acc;
    }, []).forEach(viewProfileFields.add, viewProfileFields);

    const safeOrder = ['ASC', 'DESC'].includes(order?.toUpperCase()) ? order.toUpperCase() : 'DESC';
    const orderProfileQuery = this.profileFieldSelector.ProfileSortDesc[orderBy]
      .map((field: string) => `${field} ${safeOrder}`).join(', ');
    var offsetLimitQuery = `offset ${Util.sanitizeNumber(offset)} limit ${Util.sanitizeNumber(limit)}`;

    [
      this.profileFieldSelector.profileTypeFilter(profileType),
      this.profileFieldSelector.profileSearchFilter(search, columns),
    ].forEach(viewProfileFilter.add, viewProfileFilter);

    viewProfileFilter.delete('');
    if (columns.includes('Venue') || columns.includes('Infrastructure')) {
      groupBySelectedProfile = true;
    }

    const _safeVenueIdPf = Util.sanitizeNumber(venueId);
    const venueHierarchyCTE = `
      venue_hierarchy as (
        select venue_id, parent_venue_id, name, org_id, ap_profile_id, rf_profile_id, switch_profile_id
        from "Venue"
        where venue_id = ${_safeVenueIdPf}
          or venue_id = any(select unnest(children) from "Venue" where venue_id = ${_safeVenueIdPf})
          and is_active = true
      )`;

    const infraCTE: string = (() => {
      if (columns.includes('Infrastructure')) {
        viewProfileJoinList.add('left join infra_cte on (infra_cte.org_id = prof.org_id and (prof.profile_id = infra_cte.ap_profile_id or prof.profile_id = infra_cte.rf_profile_id or prof.profile_id = infra_cte.switch_profile_id))');
        return `infra_cte as (
          select i.infra_item_id, i.org_id, i.ap_profile_id, i.rf_profile_id, i.switch_profile_id
          from "Infrastructure" i
          join venue_hierarchy vh on i.venue_id = vh.venue_id
          where i.is_active = true
        )`
      }
      return ''
    })();

    const venueCTE: string = (() => {
      if (columns.includes('Venue')) {
        viewProfileJoinList.add('left join venue_cte on (venue_cte.org_id = prof.org_id and (prof.profile_id = venue_cte.ap_profile_id or prof.profile_id = venue_cte.rf_profile_id or prof.profile_id = venue_cte.switch_profile_id))');
        return `venue_cte as (
          select v.venue_id, v.org_id, v.name, v.parent_venue_id, v.ap_profile_id, v.rf_profile_id, v.switch_profile_id
          from "Venue" v
          join venue_hierarchy vh on v.venue_id = vh.venue_id
          where v.is_active = true
        )`
      }
      return ''
    })();

    let useGroupByFields = '';
    if (columns.includes('Type')) {
      useGroupByFields += ',profile_type_id';
    }

    const cteList = [venueHierarchyCTE, infraCTE, venueCTE];
    viewProfileFields.forEach(selectProfileFields.add, selectProfileFields);

    const viewProfileFieldsArr: string[] = this.profileFieldSelector.buildFields(selectProfileFields, viewProfileFieldsDesc)
    const selectProfileFieldsArr: string[] = this.profileFieldSelector.buildFields(selectProfileFields, selectProfileFieldsDesc)

    const mainQuery = `with
                ${cteList.filter((it: string) => it).join(', \n')},
                prof_result as (
                  select ${viewProfileFieldsArr.join(', ')}
                  from "Profile" prof
                  ${Array.from(viewProfileJoinList).join(' \n')}
                  ${viewProfileFilter.size ? `where ${Array.from(viewProfileFilter).join(' and ')}` : ''}
                  ${groupBySelectedProfile ? `group by prof.profile_id ${useGroupByFields}` : ''}
                  order by ${orderProfileQuery} nulls last
                  ${offsetLimitQuery}
                )
                select ${selectProfileFieldsArr.join(', ')} from prof_result
                `

    const res = await this.dataSource.execute(mainQuery);
    return res.map((it: {venueNames: {venueName: string, venueType: 1 | 2}[]}) => {
      it['venueNames'] = !it.venueNames[0].venueName ? [] : it.venueNames;
      return it;
    })
  }
}
