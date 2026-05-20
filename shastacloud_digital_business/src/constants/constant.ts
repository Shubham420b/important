export const subCategoryMap: any = {
  Network: ['Web UI', 'Organization', 'Venue', 'Network', 'Devices', 'Infrastructure'],
  Business: ['Subscription', 'Invoice'],
  Deployment: ['Hardware Delivery'],
  Roadmap: ['Web UI', 'Organization', 'Venue', 'Network', 'Devices', 'Infrastructure', 'Subscription', 'Invoice', 'Hardware Delivery']
};

export const defaultSubCategoryMap: any = {
  Network: 'Web UI',
  Business: 'Subscription',
  Deployment: 'Hardware Delivery',
  Roadmap: 'Web UI'
};

export const priorityMapping: any = {
  "Low": 1,
  "Medium": 2,
  "High": 3,
  "Urgent": 4
}

export const severitytoPriorityMapping: any = {
   1 : 1,
   2 : 3,
   3 : 4
}

export const severityMapping: any = {
  "Minor": 1 ,
  "Major": 2 ,
  "Critical": 3
}

export const severityMapping1: any = {
  1: "Minor",
  2: "Major",
  3: "Critical"
}

export const impactMapping: any = {
  1: "Low" ,
  2: "Medium" ,
  3: "High"
}

export const orgTypeMapping: any = {
  "SHASTA": 1,
  "MSP": 2,
  "BUSINESS": 3
}

export const subjectMaxLength = 255;
export const descriptionMaxLength = 1000;
export const referenceMaxLength = 256;

export function searchBySeverity(searchString: string | undefined) {
  try {
    if (!searchString) {
      return []
    }
    const searchForSeverityType: any = Object.keys(severityMapping)
    return searchForSeverityType.reduce((acc: any, item: any) => {
      if (item.toLowerCase().includes(searchString.toLowerCase())) {
        acc.push(severityMapping[item])
      }
      return acc
    }, [])
  } catch (e) {
    return []
  }
}

