import PdfPrinter from "pdfmake";
import { TDocumentDefinitions, Content } from "pdfmake/interfaces";
import { injectable, BindingScope, inject } from "@loopback/core";
import { AWSBindings, S3ClientHandler } from "../components";
import axios from 'axios';
import { max } from "moment";
const infraColorMap: any = {
  "Ceiling": "#FF5F1F",
  "Outdoor": "#ffb240",
  "Wall Plate": "#2978D9",
  "24 Port Switch": "#D197DB",
  "48 Port Switch": "#808080",
  "8 Port Switch": "#6b32c9",
  "18 Port Switch": "#6bbf33",
  "28 Port Switch": "#2edcd0",
};
interface SummaryData {
  mspName?: string;
  orgSummary: {
    All: number;
    Disabled: number;
    Live: number;
    Onboarding: number;
    Opportunity: number;
  };
  venueSummary: {
    All: number;
    Deployment: number;
    Design: number;
    Disabled: number;
    Live: number;
  };
  infrastructureSummary: {
    All: number;
    Online: number;
    Offline: number;
    Pending: number;
    Disabled: number;
  };
  orgListData?: Array<{
    Name: string;
    Infrastructure: string;
    InfrastructureOnline: number;
    InfrastructureTotal: number;
    Venues: string;
    VenuesOnline: number;
    VenuesTotal: number;
    TrafficChart?: string;
    ClientsChart?: string;
    "Avg Uptime": string;
  }>;
}

@injectable({ scope: BindingScope.REQUEST })
export class PdfReportService {
  constructor(
    @inject(AWSBindings.S3_HANDLER) private s3ClientHandler: S3ClientHandler
  ) {}

  buildSegmentBar(stats: any, fullWidth = 490, barHeight = 12) {
    const total = stats?.totalCount || 0;
    if (!stats?.infraList?.length || total === 0) {
      return {
        canvas: [
          {
            type: "rect",
            x: 0,
            y: 0,
            w: fullWidth,
            h: barHeight,
            color: "#F0F0F0", // light gray placeholder
          },
        ],
        margin: [0, 5, 0, 10],
      };
    }
    const radius = barHeight / 2;
    let xPos = 0;
    const canvas = [] as any;

    const segments = stats.infraList.map((item: any, idx: any) => {
      const color = item.color ? item.color : infraColorMap[item.type];
      const width = ((item?.count / total) * fullWidth) as number;

      const seg = {
        type: "rect",
        x: xPos,
        y: 0,
        w: width,
        h: barHeight,
        color,
      };

      xPos += width;
      return seg;
    });

    return {
      canvas: segments,
      margin: [0, 5, 0, 10],
    };
  }

  private buildLegendHorizontal(
    stats: any,
    apIconBase64: any,
    switchIconBase64: any,
    showIcons: boolean = true,
    maxWidth = 520
  ) {
    const items = stats?.infraList || [];
    if (!items.length) {
      return [
        {
          text: "No data available",
          italics: true,
          color: "#777",
          fontSize: 9,
          margin: [0, 5, 0, 10],
        },
      ];
    }

    const rows: any[] = [];
    let currentRow: any[] = [];
    let currentWidth = 0;

    const ITEM_WIDTH = 160; // Adjust to fit 3 items per row

    items.forEach((item: any) => {
      // If adding this item exceeds width → create new row
      if (currentWidth + ITEM_WIDTH > maxWidth) {
        rows.push(currentRow);
        currentRow = [];
        currentWidth = 0;
      }

      const icon =
        showIcons && item.infraCategory === 1
          ? apIconBase64
          : showIcons && item.infraCategory === 2
          ? switchIconBase64
          : null;

      // Build legend block
      const box = {
        columns: [
          {
            canvas: [
              {
                type: "rect",
                x: 0,
                y: 2,
                w: 16,
                h: 6,
                color: item.color || infraColorMap[item.type],
              },
            ],
            width: 14,
          },
          // Infra icon (AP / Switch)
          icon
            ? {
                width: 18,
                image: icon,
                fit: [14, 14],
                margin: [4, -2, 4, 1],
              }
            : { width: 0, text: "" },

          {
            width: "*",
            text: `${item.type || item.infraType} (${item.count})`,
            fontSize: 9,
            margin: [2, 1, 0, 5],
          },
        ],
        width: ITEM_WIDTH,
        margin: [0, 5, 0, 5],
      };

      currentRow.push(box);
      currentWidth += ITEM_WIDTH;
    });

    // Push remaining row
    if (currentRow.length) rows.push(currentRow);

    // Convert each row into pdfmake layout
    return rows.map((r) => ({
      columns: r,
      columnGap: 10,
      margin: [0, 0, 0, 4],
    }));
  }

  private calcCardHeight(stats1: any, stats2: any) {
    const base = 145; // titles + segment bars + divider
    const rowHeight = 14; // each legend row approx height

    const rows1 = stats1?.infraList?.length || 1;
    const rows2 = stats2?.infraList?.length || 1;

    return base + (rows1 + rows2) * rowHeight;
  }

  buildTypeBreakdown(
    deployedTypeStats: { totalCount: any },
    virtualTypeStats: { totalCount: any },
    apIconBase64: any,
    switchIconBase64: any
  ) {
    const cardHeight = this.calcCardHeight(deployedTypeStats, virtualTypeStats);
    return [
      {
        unbreakable: true,
        stack: [
          {
            text: "Infrastructure Breakdown by Type",
            bold: true,
            margin: [0, 20, 0, 8],
          },

          // Card wrapper
          {
            canvas: [
              {
                type: "rect",
                x: 0,
                y: 0,
                w: 520,
                h: cardHeight,
                r: 10,
                lineWidth: 1,
                lineColor: "#E0E0E0",
              },
            ],
            margin: [0, 0, 0, -cardHeight], // overlay background behind content
          },

          {
            margin: [15, 10, 15, 15],
            stack: [
              {
                text: `Deployed Infrastructure (${
                  deployedTypeStats?.totalCount || 0
                })`,
                bold: false,
                margin: [0, 0, 0, 5],
              },

              this.buildSegmentBar(deployedTypeStats),
              ...this.buildLegendHorizontal(
                deployedTypeStats,
                apIconBase64,
                switchIconBase64,
                true
              ),

              {
                canvas: [
                  {
                    type: "line",
                    x1: 0,
                    y1: 0,
                    x2: 500,
                    y2: 0,
                    lineColor: "#DDD",
                  },
                ],
                margin: [0, 15, 0, 10],
              },

              {
                text: `Virtual Warehouse (${
                  virtualTypeStats?.totalCount || 0
                })`,
                bold: false,
                margin: [0, 5, 0, 5],
              },

              this.buildSegmentBar(virtualTypeStats),
              ...this.buildLegendHorizontal(
                virtualTypeStats,
                apIconBase64,
                switchIconBase64,
                true
              ),
            ],
          },
        ],
      },
    ];
  }

  buildModelBreakdown(
    deployedModelStats: any,
    virtualModelStats: any,
    apIconBase64: any,
    switchIconBase64: any
  ) {
    const cardHeight = this.calcCardHeight(
      deployedModelStats,
      virtualModelStats
    );
    return [
      {
        unbreakable: true,
        stack: [
          {
            text: "Infrastructure Breakdown by Model",
            bold: true,
            margin: [0, 20, 0, 8],
          },
          // Card wrapper
          {
            canvas: [
              {
                type: "rect",
                x: 0,
                y: 0,
                w: 520,
                h: cardHeight,
                r: 10,
                lineWidth: 1,
                lineColor: "#E0E0E0",
              },
            ],
            margin: [0, 0, 0, -cardHeight], // overlay background behind content
          },

          {
            margin: [15, 10, 15, 10],
            stack: [
              {
                text: `Deployed Infrastructure (${
                  deployedModelStats?.totalCount || 0
                })`,
                bold: false,
                margin: [0, 0, 0, 5],
              },
              this.buildSegmentBar(deployedModelStats),
              ...this.buildLegendHorizontal(
                deployedModelStats,
                apIconBase64,
                switchIconBase64,
                true
              ),

              {
                canvas: [
                  {
                    type: "line",
                    x1: 0,
                    y1: 0,
                    x2: 500,
                    y2: 0,
                    lineColor: "#DDD",
                  },
                ],
                margin: [0, 15, 0, 10],
              },

              {
                text: `Virtual Warehouse (${
                  virtualModelStats?.totalCount || 0
                })`,
                bold: false,
                margin: [0, 5, 0, 5],
              },
              this.buildSegmentBar(virtualModelStats),
              ...this.buildLegendHorizontal(
                virtualModelStats,
                apIconBase64,
                switchIconBase64,
                true
              ),
            ],
          },
        ],
      },
    ];
  }

  async downloadFromS3(
    bucket: string,
    key: string,
    description: string = "File"
  ): Promise<string | undefined> {
    try {
      const s3Object: any = await this.s3ClientHandler.getObject({
        Bucket: bucket,
        Key: key,
      });

      const chunks = [];
      for await (const chunk of s3Object.Body) {
        chunks.push(chunk);
      }
      const buffer = Buffer.concat(chunks);
      const base64 = `data:image/png;base64,${buffer.toString("base64")}`;
      console.log(`${description} loaded successfully from S3`);
      return base64;
    } catch (error) {
      console.log(`${description} download from S3 failed:`, error.message);
      return undefined;
    }
  }





  

  async downloadImage(url: string): Promise<Buffer | null> {
    try {
      const res = await axios.get(url, {
        responseType: 'arraybuffer',
        timeout: 20000
      });
      return Buffer.from(res.data);
    } catch (e) {
      console.error('Logo download failed:', e.message);
      return null;
    }
  }

   bufferToDataURL(buffer: Buffer, mime = 'image/png') {
    return `data:${mime};base64,${buffer.toString('base64')}`;
  }
  


  async buildReport(
    mspId: number,
    summaryData?: SummaryData,
    infraBreakDown?: any,
    timezoneOffset?: any,
    logoUrl: string = ""
  ): Promise<Buffer> {
    const fonts = {
      Roboto: {
        normal: "Helvetica",
        bold: "Helvetica-Bold",
        italics: "Helvetica-Oblique",
        bolditalics: "Helvetica-BoldOblique",
      },
    };

    const [
      organizationIconBase64,
      venueIconBase64,
      infrastructureIconBase64,
      liveIconBase64,
      opportunityIconBase64,
      onboardingIconBase64,
      disabledIconBase64,
      onlineIconBase64,
      offlineIconBase64,
      pendingIconBase64,
      orgRowIconBase64,
      logoBuffer,
      apIconBase64,
      switchIconBase64,
    ] = await Promise.all([
      this.downloadFromS3(
        process.env.PUBLIC_BUCKET!,
        `${process.env.ICONS_FOLDER}/organization.png`,
        "Organization icon"
      ),
      this.downloadFromS3(
        process.env.PUBLIC_BUCKET!,
        `${process.env.ICONS_FOLDER}/venue.png`,
        "Venue icon"
      ),
      this.downloadFromS3(
        process.env.PUBLIC_BUCKET!,
        `${process.env.ICONS_FOLDER}/infrastructure.png`,
        "Infrastructure icon"
      ),
      this.downloadFromS3(
        process.env.PUBLIC_BUCKET!,
        `${process.env.ICONS_FOLDER}/View - Network.png`,
        "Live/Network icon"
      ),
      this.downloadFromS3(
        process.env.PUBLIC_BUCKET!,
        `${process.env.ICONS_FOLDER}/View - Business.png`,
        "Opportunity icon"
      ),
      this.downloadFromS3(
        process.env.PUBLIC_BUCKET!,
        `${process.env.ICONS_FOLDER}/View - Project View.png`,
        "Onboarding icon"
      ),
      this.downloadFromS3(
        process.env.PUBLIC_BUCKET!,
        `${process.env.ICONS_FOLDER}/hide_source.png`,
        "Disabled icon"
      ),
      this.downloadFromS3(
        process.env.PUBLIC_BUCKET!,
        `${process.env.ICONS_FOLDER}/adjust.png`,
        "Online icon"
      ),
      this.downloadFromS3(
        process.env.PUBLIC_BUCKET!,
        `${process.env.ICONS_FOLDER}/wifi_tethering_off.png`,
        "Offline icon"
      ),
      this.downloadFromS3(
        process.env.PUBLIC_BUCKET!,
        `${process.env.ICONS_FOLDER}/hourglass_top.png`,
        "Pending icon"
      ),
      this.downloadFromS3(
        process.env.PUBLIC_BUCKET!,
        `${process.env.ICONS_FOLDER}/organization_black.png`,
        "Organization row icon"
      ),
      this.downloadImage(logoUrl),
      // this.downloadImageAsBase64(
      //   logoUrl
      // ),
      this.downloadFromS3(
        process.env.PUBLIC_BUCKET!,
        `${process.env.ICONS_FOLDER}/access_point_icon.jpg`,
        "Access point icon"
      ),
      this.downloadFromS3(
        process.env.PUBLIC_BUCKET!,
        `${process.env.ICONS_FOLDER}/switch_icon.jpg`,
        "Switch icon"
      ),
    ]);

    const printer = new PdfPrinter(fonts);
    const logoBase64 = logoBuffer ? this.bufferToDataURL(logoBuffer) : null;

    const offsetMinutes = timezoneOffset ? parseInt(timezoneOffset, 10) : 0;
    const baseDate = new Date(Date.now() - offsetMinutes * 60 * 1000);

    // Create content array with proper typing
    const content: any = [
      {
        text: "Deployment Summary Report",
        style: "mainTitle",
        alignment: "center" as const,
        margin: [0, 0, 0, 35] as [number, number, number, number],
      },
      // Header
      {
        table: {
          widths: ["*", "auto"],
          body: [
            [
              {
                stack: [
                  {
                    text: [
                      { text: "MSP: ", style: "companyHeaderLabel" },
                      {
                        text: summaryData?.mspName || "",
                        style: "companyHeaderName",
                      },
                    ],
                    margin: [0, 0, 0, 2],
                  },
                  // {
                  //   text: `Date: ${new Date().toLocaleDateString('en-US', {
                  //     year: 'numeric',
                  //     month: 'long',
                  //     day: 'numeric'
                  //   })} ${new Date().toLocaleTimeString('en-US', {
                  //     hour: '2-digit',
                  //     minute: '2-digit'
                  //   })}`,
                  //   style: 'companyDate',
                  //   margin: [0, 10, 0, 2]
                  // }
                  {
                    text: timezoneOffset
                      ? `Date: ${baseDate.toLocaleDateString("en-US", {
                          year: "numeric",
                          month: "long",
                          day: "numeric",
                        })} ${baseDate.toLocaleTimeString("en-US", {
                          hour: "2-digit",
                          minute: "2-digit",
                        })}`
                      : `Date: ${new Date().toLocaleDateString("en-US", {
                          year: "numeric",
                          month: "long",
                          day: "numeric",
                          timeZone: "UTC",
                        })} ${new Date().toLocaleTimeString("en-US", {
                          hour: "2-digit",
                          minute: "2-digit",
                          timeZone: "UTC",
                        })} UTC`,
                    style: "companyDate",
                    margin: [0, 10, 0, 2],
                  },
                ],
              },
              logoBase64
                ? {
                    image: logoBase64,
                    fit: [80, 40],
                    alignment: "right",
                  }
                : { text: "" },
            ],
          ],
        },
        layout: "noBorders",
        margin: [0, 0, 18, 20],
      },

      // Overall Summary Section
      {
        text: "Overall Summary",
        style: "sectionHeader",
        margin: [0, 0, 0, 10] as [number, number, number, number],
      },

      // Summary Cards
      {
        stack: [
          {
            canvas: [
              {
                type: "rect",
                x: 0,
                y: 0,
                w: 515,
                h: 184,
                r: 5,
                lineWidth: 1,
                lineColor: "#D4D4D4",
              },
            ],
            margin: [0, 0, 0, -184],
          },
          {
            width: 515,
            height: 184,
            margin: [18, 11, 18, 11],

            columns: [
              {
                table: {
                  widths: [128],
                  heights: [158],
                  body: [
                    [
                      {
                        stack: [
                          ...(organizationIconBase64
                            ? [
                                {
                                  image: organizationIconBase64,
                                  width: 24,
                                  height: 24,
                                  alignment: "center",
                                  margin: [0, 0, 0, 5] as [
                                    number,
                                    number,
                                    number,
                                    number
                                  ],
                                },
                              ]
                            : []),
                          {
                            text: [
                              { text: "Organizations: ", style: "cardHeading" },
                              {
                                text: `${summaryData?.orgSummary?.All || 0}`,
                                style: "cardCount",
                              },
                            ],
                            alignment: "center",
                          },
                          {
                            stack: [
                              {
                                style: "statusRow",
                                columns: [
                                  ...(liveIconBase64
                                    ? [
                                        {
                                          image: liveIconBase64,
                                          width: 18,
                                          height: 18,
                                        },
                                      ]
                                    : [{ text: "•", style: "statusItem" }]),
                                  {
                                    text: "Live",
                                    style: "statusItem",
                                    width: "*",
                                  },
                                  {
                                    text: `${
                                      summaryData?.orgSummary?.Live || 0
                                    }`,
                                    style: "statusNumber",
                                    color: "#28A745",
                                    width: "auto",
                                  },
                                ],
                              },

                              {
                                style: "statusRow",
                                columns: [
                                  ...(opportunityIconBase64
                                    ? [
                                        {
                                          image: opportunityIconBase64,
                                          width: 18,
                                          height: 18,
                                        },
                                      ]
                                    : [{ text: "•", style: "statusItem" }]),
                                  {
                                    text: "Opportunity",
                                    style: "statusItem",
                                    width: "*",
                                  },
                                  {
                                    text: `${
                                      summaryData?.orgSummary?.Opportunity || 0
                                    }`,
                                    style: "statusNumber",
                                    color: "#5279CE",
                                    width: "auto",
                                  },
                                ],
                              },

                              {
                                style: "statusRow",
                                columns: [
                                  ...(onboardingIconBase64
                                    ? [
                                        {
                                          image: onboardingIconBase64,
                                          width: 18,
                                          height: 18,
                                        },
                                      ]
                                    : [{ text: "•", style: "statusItem" }]),
                                  {
                                    text: "Onboarding",
                                    style: "statusItem",
                                    width: "*",
                                  },
                                  {
                                    text: `${
                                      summaryData?.orgSummary?.Onboarding || 0
                                    }`,
                                    style: "statusNumber",
                                    color: "#FF9F43",
                                    width: "auto",
                                  },
                                ],
                              },

                              {
                                style: "statusRow",
                                columns: [
                                  ...(disabledIconBase64
                                    ? [
                                        {
                                          image: disabledIconBase64,
                                          width: 18,
                                          height: 18,
                                        },
                                      ]
                                    : [{ text: "•", style: "statusItem" }]),
                                  {
                                    text: "Disabled",
                                    style: "statusItem",
                                    width: "*",
                                  },
                                  {
                                    text: `${
                                      summaryData?.orgSummary?.Disabled || 0
                                    }`,
                                    style: "statusNumber",
                                    color: "#444444",
                                    width: "auto",
                                  },
                                ],
                              },
                            ],
                          },
                        ],
                      },
                    ],
                  ],
                },
                layout: "noBorders",
              },
              {
                width: 32,
                stack: [
                  {
                    canvas: [
                      {
                        type: "rect",
                        x: 16,
                        y: 0,
                        w: 1,
                        h: 162,
                        color: "#D4D4D4",
                      },
                    ],
                  },
                ],
              },
              {
                table: {
                  widths: [128],
                  heights: [158],
                  body: [
                    [
                      {
                        stack: [
                          ...(venueIconBase64
                            ? [
                                {
                                  image: venueIconBase64,
                                  width: 24,
                                  height: 24,
                                  alignment: "center",
                                  margin: [0, 0, 0, 5] as [
                                    number,
                                    number,
                                    number,
                                    number
                                  ],
                                },
                              ]
                            : []),
                          {
                            text: [
                              { text: "Venues: ", style: "cardHeading" },
                              {
                                text: `${summaryData?.venueSummary?.All || 0}`,
                                style: "cardCount",
                              },
                            ],
                            alignment: "center",
                          },
                          {
                            stack: [
                              {
                                style: "statusRow",
                                columns: [
                                  ...(liveIconBase64
                                    ? [
                                        {
                                          image: liveIconBase64,
                                          width: 18,
                                          height: 18,
                                        },
                                      ]
                                    : [{ text: "•", style: "statusItem" }]),
                                  {
                                    text: "Live",
                                    style: "statusItem",
                                    width: "*",
                                  },
                                  {
                                    text: `${
                                      summaryData?.venueSummary?.Live || 0
                                    }`,
                                    style: "statusNumber",
                                    color: "#28A745",
                                    width: "auto",
                                  },
                                ],
                              },

                              {
                                style: "statusRow",
                                columns: [
                                  ...(opportunityIconBase64
                                    ? [
                                        {
                                          image: opportunityIconBase64,
                                          width: 18,
                                          height: 18,
                                        },
                                      ]
                                    : [{ text: "•", style: "statusItem" }]),
                                  {
                                    text: "Design",
                                    style: "statusItem",
                                    width: "*",
                                  },
                                  {
                                    text: `${
                                      summaryData?.venueSummary?.Design || 0
                                    }`,
                                    style: "statusNumber",
                                    color: "#5279CE",
                                    width: "auto",
                                  },
                                ],
                              },

                              {
                                style: "statusRow",
                                columns: [
                                  ...(onboardingIconBase64
                                    ? [
                                        {
                                          image: onboardingIconBase64,
                                          width: 18,
                                          height: 18,
                                        },
                                      ]
                                    : [{ text: "•", style: "statusItem" }]),
                                  {
                                    text: "Deployment",
                                    style: "statusItem",
                                    width: "*",
                                  },
                                  {
                                    text: `${
                                      summaryData?.venueSummary?.Deployment || 0
                                    }`,
                                    style: "statusNumber",
                                    color: "#FF9F43",
                                    width: "auto",
                                  },
                                ],
                              },

                              {
                                style: "statusRow",
                                columns: [
                                  ...(disabledIconBase64
                                    ? [
                                        {
                                          image: disabledIconBase64,
                                          width: 18,
                                          height: 18,
                                        },
                                      ]
                                    : [{ text: "•", style: "statusItem" }]),
                                  {
                                    text: "Disabled",
                                    style: "statusItem",
                                    width: "*",
                                  },
                                  {
                                    text: `${
                                      summaryData?.venueSummary?.Disabled || 0
                                    }`,
                                    style: "statusNumber",
                                    color: "#444444",
                                    width: "auto",
                                  },
                                ],
                              },
                            ],
                          },
                        ],
                      },
                    ],
                  ],
                },
                layout: "noBorders",
              },
              {
                width: 32,
                stack: [
                  {
                    canvas: [
                      {
                        type: "rect",
                        x: 16,
                        y: 0,
                        w: 1,
                        h: 162,
                        color: "#D4D4D4",
                      },
                    ],
                  },
                ],
              },
              {
                table: {
                  widths: [128],
                  heights: [158],
                  body: [
                    [
                      {
                        stack: [
                          ...(infrastructureIconBase64
                            ? [
                                {
                                  image: infrastructureIconBase64,
                                  width: 24,
                                  height: 24,
                                  alignment: "center",
                                  margin: [0, 0, 0, 5] as [
                                    number,
                                    number,
                                    number,
                                    number
                                  ],
                                },
                              ]
                            : []),
                          {
                            text: [
                              {
                                text: "Infrastructure: ",
                                style: "cardHeading",
                              },
                              {
                                text: `${
                                  summaryData?.infrastructureSummary?.All || 0
                                }`,
                                style: "cardCount",
                              },
                            ],
                            alignment: "center",
                          },
                          {
                            stack: [
                              {
                                style: "statusRow",
                                columns: [
                                  ...(onlineIconBase64
                                    ? [
                                        {
                                          image: onlineIconBase64,
                                          width: 18,
                                          height: 18,
                                        },
                                      ]
                                    : [{ text: "•", style: "statusItem" }]),
                                  {
                                    text: "Online",
                                    style: "statusItem",
                                    width: "*",
                                  },
                                  {
                                    text: `${
                                      summaryData?.infrastructureSummary
                                        ?.Online || 0
                                    }`,
                                    style: "statusNumber",
                                    color: "#28A745",
                                    width: "auto",
                                  },
                                ],
                              },

                              {
                                style: "statusRow",
                                columns: [
                                  ...(offlineIconBase64
                                    ? [
                                        {
                                          image: offlineIconBase64,
                                          width: 18,
                                          height: 18,
                                        },
                                      ]
                                    : [{ text: "•", style: "statusItem" }]),
                                  {
                                    text: "Offline",
                                    style: "statusItem",
                                    width: "*",
                                  },
                                  {
                                    text: `${
                                      summaryData?.infrastructureSummary
                                        ?.Offline || 0
                                    }`,
                                    style: "statusNumber",
                                    color: "#EA4B4B",
                                    width: "auto",
                                  },
                                ],
                              },

                              {
                                style: "statusRow",
                                columns: [
                                  ...(pendingIconBase64
                                    ? [
                                        {
                                          image: pendingIconBase64,
                                          width: 18,
                                          height: 18,
                                        },
                                      ]
                                    : [{ text: "•", style: "statusItem" }]),
                                  {
                                    text: "Pending",
                                    style: "statusItem",
                                    width: "*",
                                  },
                                  {
                                    text: `${
                                      summaryData?.infrastructureSummary
                                        ?.Pending || 0
                                    }`,
                                    style: "statusNumber",
                                    color: "#FF9F43",
                                    width: "auto",
                                  },
                                ],
                              },

                              {
                                style: "statusRow",
                                columns: [
                                  ...(disabledIconBase64
                                    ? [
                                        {
                                          image: disabledIconBase64,
                                          width: 18,
                                          height: 18,
                                        },
                                      ]
                                    : [{ text: "•", style: "statusItem" }]),
                                  {
                                    text: "Disabled",
                                    style: "statusItem",
                                    width: "*",
                                  },
                                  {
                                    text: `${
                                      summaryData?.infrastructureSummary
                                        ?.Disabled || 0
                                    }`,
                                    style: "statusNumber",
                                    color: "#444444",
                                    width: "auto",
                                  },
                                ],
                              },
                            ],
                          },
                        ],
                      },
                    ],
                  ],
                },
                layout: "noBorders",
                // {
                //   hLineWidth: () => 1,
                //   vLineWidth: () => 1,
                //   hLineColor: () => '#f0f0f0',
                //   vLineColor: () => '#f0f0f0'
                // }
              },
            ],
          },
        ],
        margin: [0, 0, 0, 30],
      },

      // Organizations Section
      {
        text: "Organizations",
        style: "sectionHeader",
        margin: [0, 0, 0, 15] as [number, number, number, number],
      },

      // Organizations Table
      {
        table: {
          headerRows: 1,
          widths: ["20%", "20%", "15%", "15%", "15%", "15%"],
          body: [
            [
              { text: "NAME", style: "tableHeader" },
              {
                text: "INFRASTRUCTURE",
                style: "tableHeader",
                alignment: "right" as const,
                noWrap: true,
              },
              {
                text: "VENUES",
                style: "tableHeader",
                alignment: "right" as const,
                noWrap: true,
              },
              {
                text: "TRAFFIC",
                style: "tableHeader",
                margin: [10, 0, 0, 0] as [number, number, number, number],
              },
              { text: "CLIENTS", style: "tableHeader" },
              { text: "AVG UPTIME", style: "tableHeader" },
            ],
            ...(summaryData?.orgListData?.map((org) => [
              {
                ...(orgRowIconBase64
                  ? {
                      columns: [
                        {
                          image: orgRowIconBase64,
                          width: 16,
                          height: 16,
                          // margin: [0, 1, 5, 0] as [number, number, number, number]
                        },
                        {
                          text: org.Name || "",
                          width: "*",
                          margin: [4, 4, 0, 0] as [
                            number,
                            number,
                            number,
                            number
                          ],
                        },
                      ],
                    }
                  : {
                      text: org.Name || "",
                      width: "*",
                      margin: [4, 4, 0, 0] as [number, number, number, number],
                    }),
                style: "tableCell",
                border: [false, false, false, false] as [
                  boolean,
                  boolean,
                  boolean,
                  boolean
                ],
              },
              {
                text: [
                  {
                    text: org.InfrastructureOnline.toString(),
                    color: "#28A745",
                  },
                  { text: ` / ${org.InfrastructureTotal}` },
                ],
                style: "tableCell",
                alignment: "right" as const,
                margin: [0, 4, 0, 0] as [number, number, number, number],
              },
              {
                text: [
                  { text: org.VenuesOnline.toString(), color: "#28A745" },
                  { text: ` / ${org.VenuesTotal}` },
                ],
                style: "tableCell",
                alignment: "right" as const,
                margin: [0, 4, 0, 0] as [number, number, number, number],
              },
              {
                ...(org.TrafficChart
                  ? {
                      image: `data:image/png;base64,${org.TrafficChart}`,
                      width: 40,
                      height: 16,
                      margin: [10, 0, 0, 0] as [number, number, number, number],
                    }
                  : {
                      text: "",
                      style: "tableCell",
                    }),
              },
              {
                ...(org.ClientsChart
                  ? {
                      image: `data:image/png;base64,${org.ClientsChart}`,
                      width: 40,
                      height: 16,
                    }
                  : {
                      text: "",
                      style: "tableCell",
                    }),
              },
              {
                text: (() => {
                  const raw = org["Avg Uptime"];
                  if (!raw) return "";
              
                  const seconds = parseInt(raw, 10); // extracts 605449
                  const days = Math.floor(seconds / 86400);
              
                  return `${days} Days`;
                })(),
                style: "tableCell",
                margin: [0, 4, 0, 0] as [number, number, number, number],
              },
            ]) || [
              // Fallback row if no data
              [
                {
                  text: "No data available",
                  style: "tableCell",
                  colSpan: 6,
                  alignment: "center" as const,
                },
                {},
                {},
                {},
                {},
                {},
              ],
            ]),
          ],
        },
        layout: {
          hLineWidth: (i: number, node: any) => (i === 0 || i === 1 ? 1 : 0),
          vLineWidth: () => 0,
          hLineColor: () => "#D4D4D4",
          paddingLeft: () => 8,
          paddingRight: () => 8,
          paddingTop: () => 8,
          paddingBottom: () => 8,
        },
      },
      ...(await this.buildTypeBreakdown(
        infraBreakDown.deployedTypes,
        infraBreakDown.vwDeployedTypes,
        apIconBase64,
        switchIconBase64
      )),
      ...(await this.buildModelBreakdown(
        infraBreakDown.deployedModels,
        infraBreakDown.vwDeployedModels,
        apIconBase64,
        switchIconBase64
      )),
    ];

    const docDefinition: TDocumentDefinitions = {
      pageSize: "A4",
      pageMargins: [40, 40, 40, 40],
      content,
      styles: {
        mainTitle: {
          fontSize: 32,
          bold: false,
          lineHeight: 1.0,
          characterSpacing: 0.25,
        },
        companyHeaderLabel: {
          fontSize: 16,
          bold: false,
          color: "#121827",
          lineHeight: 1.0,
          characterSpacing: 0,
        },
        companyHeaderName: {
          fontSize: 16,
          bold: true,
          color: "#121827",
          lineHeight: 1.0,
          characterSpacing: 0,
        },
        dateHeader: {
          fontSize: 14,
          color: "#121827",
        },
        sectionHeader: {
          fontSize: 12,
          bold: true,
          color: "#121827",
          lineHeight: 1.0,
          characterSpacing: 0,
        },
        cardTitle: {
          fontSize: 12,
          bold: true,
          margin: [0, 0, 0, 8],
        },
        cardHeading: {
          fontSize: 12,
          bold: false,
          lineHeight: 1.0,
          characterSpacing: 0,
        },
        cardCount: {
          fontSize: 12,
          bold: true,
          lineHeight: 20 / 12,
          characterSpacing: 0,
        },
        statusRow: {
          margin: [0, 10, 0, 0],
        },
        statusItem: {
          fontSize: 12,
          margin: [2, 4, 0, 0],
          color: "#121827",
        },
        statusNumber: {
          fontSize: 12,
          margin: [2, 4, 0, 0],
          color: "#121827",
          alignment: "right",
        },
        tableHeader: {
          fontSize: 10,
          color: "#121827",
        },
        tableCell: {
          fontSize: 10,
          color: "#444444",
        },
      },
      defaultStyle: {
        font: "Roboto",
      },
    };

    return new Promise((resolve, reject) => {
      const pdfDoc = printer.createPdfKitDocument(docDefinition);
      const chunks: Buffer[] = [];
      pdfDoc.on("data", (chunk) => chunks.push(chunk));
      pdfDoc.on("end", () => resolve(Buffer.concat(chunks)));
      pdfDoc.on("error", reject);
      pdfDoc.end();
    });
  }
}
