import { ChartConfiguration } from 'chart.js';
import { ChartJSNodeCanvas } from 'chartjs-node-canvas';

export async function buildClientChartBase64(clientsData: Array<{label: string, device_count: number}>): Promise<string> {
  const width = 120;
  const height = 40;
  
  // Check if there's any meaningful data (non-zero values)
  const hasData = clientsData.some(item => item.device_count > 0);
  
  const labels = clientsData.map(item => {
    const date = new Date(item.label);
    return date.toLocaleTimeString('en-US', { hour: '2-digit', minute: '2-digit' });
  });
  
  const data = clientsData.map(item => item.device_count);
  
  // Find max value for better scaling
  const maxValue = Math.max(...data);
  
  const configuration: ChartConfiguration = {
    type: 'line',
    data: {
      labels,
      datasets: [{
        data,
        borderColor: '#5279CE', // Same purple color for both data and no data
        backgroundColor: hasData ? 'rgba(82, 121, 206, 0.3)' : 'rgba(82, 121, 206, 0.1)', // Same color, different opacity
        borderWidth: hasData ? 1.5 : 1,
        fill: true, // Enable area fill
        tension: 0.3, // Slightly less curved
        pointRadius: 0,
        pointHoverRadius: 0,
        pointBackgroundColor: '#5279CE',
        pointBorderColor: '#5279CE',
      }]
    },
    options: {
      responsive: false,
      maintainAspectRatio: false,
      animation: false, // Disable animation for PDF generation
      plugins: {
        legend: {
          display: false
        },
        tooltip: {
          enabled: false
        }
      },
      scales: {
        x: {
          display: false,
          grid: {
            display: false
          }
        },
        y: {
          display: false,
          grid: {
            display: false
          },
          beginAtZero: true,
          max: hasData ? Math.max(maxValue * 1.1, 1) : 1 // Add 10% padding or minimum 1
        }
      },
      elements: {
        point: {
          radius: 0
        }
      },
      layout: {
        padding: {
          left: 4,
          right: 4,
          top: 4,
          bottom: 4
        }
      }
    }
  };

  const chartJSNodeCanvas = new ChartJSNodeCanvas({ 
    width, 
    height,
    backgroundColour: 'rgba(255, 255, 255, 0)' // Fully transparent background
  });
  
  const buffer = await chartJSNodeCanvas.renderToBuffer(configuration);
  return buffer.toString('base64');
}
