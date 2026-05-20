// const { ChartJSNodeCanvas } = require('chartjs-node-canvas');

// const width = 400;
// const height = 300;

// const chartJSNodeCanvas = new ChartJSNodeCanvas({ width, height });

// /**
//  * Plots a bar chart using the provided data.uptimeTrend array.
//  * Each bar represents total_reboot for a date.
//  */
// export async function buildBarChartBase64(data: any): Promise<string> {
//     const labels = data?.uptimeTrend?.map((item: any) =>
//         item.label ? item.label.slice(0, 10) : ''
//     ) || [];
//     const values = data?.uptimeTrend?.map((item: any) => item.total_reboot ?? 0) || [];

//     const configuration = {
//         type: 'bar',
//         data: {
//             labels,
//             datasets: [{
//                 label: 'Total Reboots',
//                 data: values,
//                 backgroundColor: 'rgba(54, 162, 235, 0.7)',
//                 borderColor: 'rgba(54, 162, 235, 1)',
//                 borderWidth: 1,
//                 barPercentage: 0.8
//             }]
//         },
//         options: {
//             plugins: {
//                 legend: { display: false },
//                 title: { display: true, text: 'Venue Reboot Trend' },
//             },
//             scales: {
//                 x: {
//                     grid: { display: false },
//                     title: { display: true, text: 'Date' }
//                 },
//                 y: {
//                     grid: { display: false },
//                     title: { display: true, text: 'Total Reboots' },
//                     beginAtZero: true,
//                     ticks: {
//                         precision: 0
//                     }
//                 }
//             }
//         }
//     };
//     const image = await chartJSNodeCanvas.renderToDataURL(configuration);
//     return image.replace(/^data:image\/png;base64,/, '');
// }

const { ChartJSNodeCanvas } = require('chartjs-node-canvas');

const width = 400;
const height = 30; // Very thin for progress bar look

const chartJSNodeCanvas = new ChartJSNodeCanvas({ width, height });

/**
 * Creates a horizontal progress bar that looks like a colored gradient line.
 * Each segment shows the proportion of reboots per date.
 */
export async function buildBarChartBase64(data: any): Promise<string> {
    const labels = data?.uptimeTrend?.map((item: any) =>
        item.label ? item.label.slice(0, 10) : ''
    ) || [];
    const values = data?.uptimeTrend?.map((item: any) => item.total_reboot ?? 0) || [];

    // Calculate percentages for proportional segments
    const total = values.reduce((sum: number, val: number) => sum + val, 0);
    const percentages = values.map((val: number) => total > 0 ? (val / total) * 100 : 0);

    const progressBarConfig = {
        type: 'bar',
        data: {
            labels: [''], // Single empty label
            datasets: labels.map((label: string, index: number) => ({
                label: label,
                data: [percentages[index]],
                backgroundColor: [
                    '#FF6B35',  // Orange
                    '#6366F1',  // Blue
                    '#9CA3AF',  // Gray
                    '#A855F7',  // Purple  
                    '#10B981',  // Green
                    '#A855F7',  // Purple
                    '#06B6D4',  // Cyan
                    '#EC4899'   // Pink
                ][index % 8],
                borderWidth: 0,
                // Enhanced rounded corners
                borderRadius: {
                    topLeft: index === 0 ? 15 : 0,
                    bottomLeft: index === 0 ? 15 : 0,
                    topRight: index === labels.length - 1 ? 15 : 0,
                    bottomRight: index === labels.length - 1 ? 15 : 0,
                },
                borderSkipped: false, // Ensure borders are not skipped
            }))
        },
        options: {
            indexAxis: 'y',
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: { display: false },
                title: { display: false }
            },
            scales: {
                x: {
                    stacked: true,
                    display: false,
                    grid: { display: false }
                },
                y: {
                    stacked: true,
                    display: false,
                    grid: { display: false }
                }
            },
            layout: {
                padding: 0
            },
            elements: {
                bar: {
                    borderRadius: 15, // Global border radius
                    borderSkipped: false,
                }
            }
        }
    };
    
    const chartImage = await chartJSNodeCanvas.renderToDataURL(progressBarConfig);
    return chartImage.replace(/^data:image\/png;base64,/, '');
}