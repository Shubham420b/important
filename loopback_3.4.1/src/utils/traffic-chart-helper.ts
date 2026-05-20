import { ChartConfiguration } from 'chart.js';
import { ChartJSNodeCanvas } from 'chartjs-node-canvas';

interface TrafficData {
  uplink: Array<{label: string, rx_bytes: number, tx_bytes: number}>;
  downlink: Array<{label: string, rx_bytes: number, tx_bytes: number}>;
}

export async function buildTrafficChartBase64(trafficData: TrafficData): Promise<string> {
  const width = 120;
  const height = 40;
  
  // Combine uplink and downlink data by label
  const combinedData = trafficData.uplink.map((uplinkItem, index) => {
    const downlinkItem = trafficData.downlink[index] || {rx_bytes: 0, tx_bytes: 0};
    return {
      label: uplinkItem.label,
      rx_bytes: uplinkItem.rx_bytes + downlinkItem.rx_bytes,
      tx_bytes: uplinkItem.tx_bytes + downlinkItem.tx_bytes
    };
  });
  
  // Check if there's any meaningful data (non-zero values)
  const hasRxData = combinedData.some(item => item.rx_bytes > 0);
  const hasTxData = combinedData.some(item => item.tx_bytes > 0);
  const hasData = hasRxData || hasTxData;
  
  const labels = combinedData.map(item => {
    const date = new Date(item.label);
    return date.toLocaleTimeString('en-US', { hour: '2-digit', minute: '2-digit' });
  });
  
  const rxData = combinedData.map(item => item.rx_bytes);
  const txData = combinedData.map(item => item.tx_bytes);
  
  // Find max values for better scaling
  const maxRx = Math.max(...rxData);
  const maxTx = Math.max(...txData);
  const maxValue = Math.max(maxRx, maxTx);
  
  const configuration: ChartConfiguration = {
    type: 'line',
    data: {
      labels,
      datasets: [
        {
          label: 'RX Bytes',
          data: rxData,
          borderColor: '#9747FF',
          backgroundColor: 'rgba(151, 71, 255, 0.15)',
          borderWidth: 1.5,
          fill: true, // Enable area fill
          tension: 0.4,
          pointRadius: 0,
          pointHoverRadius: 0,
          pointBackgroundColor: '#9747FF',
          pointBorderColor: '#9747FF',
        },
        {
          label: 'TX Bytes',
          data: txData,
          borderColor: '#FF9F43',
          backgroundColor: 'rgba(255, 159, 67, 0.15)',
          borderWidth: 1.5,
          fill: true, // Enable area fill
          tension: 0.4,
          pointRadius: 0,
          pointHoverRadius: 0,
          pointBackgroundColor: '#FF9F43',
          pointBorderColor: '#FF9F43',
        }
      ]
    },
    options: {
      responsive: false,
      maintainAspectRatio: false,
      animation: false,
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
          max: hasData ? Math.max(maxValue * 1.2, 0.001) : 1 // Ensure there's always some scale
        }
      },
      elements: {
        point: {
          radius: 0
        },
        line: {
          borderCapStyle: 'round',
          borderJoinStyle: 'round'
        }
      },
      layout: {
        padding: {
          left: 2,
          right: 2,
          top: 2,
          bottom: 2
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
