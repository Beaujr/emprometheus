package solarassistant_test

import (
	"context"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/beaujr/emprometheus/internal/scheduler"
	"github.com/beaujr/emprometheus/internal/solarassistant"
	mqtt "github.com/eclipse/paho.mqtt.golang"
)

type fakeclient struct {
	plant scheduler.ControllablePowerPlant
}

func (f fakeclient) DeleteRoute(topic string) {
	return
}

func (f fakeclient) IsConnected() bool {
	return true
}

func (f fakeclient) IsConnectionOpen() bool {
	return true
}

func (f fakeclient) Connect() mqtt.Token {
	return &mqtt.ConnectToken{}
}

func (f fakeclient) Disconnect(quiesce uint) {
}

func (f fakeclient) Publish(topic string, qos byte, retained bool, msg interface{}) mqtt.Token {
	ctx := context.Background()
	switch topic {
	case solarassistant.TopicSOCState:
		batterySOC, err := strconv.ParseFloat(string(msg.([]byte)), 32)
		if err != nil {
			return fakeToken{}
		}
		err = f.plant.SetCurrentSOC(ctx, int64(batterySOC))
		if err != nil {
			return nil
		}
	case solarassistant.TopicWorkModePriority:
		err := f.plant.SetCurrentDeviceMode(ctx, msg.(string))
		if err != nil {
			return nil
		}
	case solarassistant.TopicBatteryFirstGridCharge:
		err := f.plant.SetCurrentBatteryFirstGridCharge(ctx, msg.(string))
		if err != nil {
			return nil
		}
	case solarassistant.TopicLoadFirstStopDischarge:
		loadFirstStopDischarge, err := strconv.ParseFloat(msg.(string), 32)
		if err != nil {
			return fakeToken{}
		}
		if err = f.plant.SetLoadFirstStopDischargeState(ctx, int64(loadFirstStopDischarge)); err != nil {
			return fakeToken{}
		}
	}
	return fakeToken{}
}

func (f fakeclient) Subscribe(topic string, qos byte, callback mqtt.MessageHandler) mqtt.Token {
	return fakeToken{}
}

func (f fakeclient) SubscribeMultiple(filters map[string]byte, callback mqtt.MessageHandler) mqtt.Token {
	return fakeToken{}
}

func (f fakeclient) Unsubscribe(topics ...string) mqtt.Token {
	return fakeToken{}
}

func (f fakeclient) AddRoute(topic string, callback mqtt.MessageHandler) {
}

func (f fakeclient) OptionsReader() mqtt.ClientOptionsReader {
	return mqtt.ClientOptionsReader{}
}

type fakeToken struct {
}

func (f fakeToken) Wait() bool {
	return true
}

func (f fakeToken) WaitTimeout(duration time.Duration) bool {
	return true
}

func (f fakeToken) Done() <-chan struct{} {
	return nil
}

func (f fakeToken) Error() error {
	return nil
}

func TestSolarAssistant(t *testing.T) {
	var p scheduler.ControllablePowerPlant
	fc := fakeclient{plant: p}
	s, err := solarassistant.New(t.Context(), slog.New(slog.DiscardHandler), solarassistant.WithMqttClient(&fc))
	if err != nil {
		t.Fatal(err)
		return
	}
	fc.plant = s

	if err = s.SetLoadFirstStopDischarge(t.Context(), 100); err != nil {
		t.Fatal(err)
		return
	}
	if err = s.SetWorkModePriority(t.Context(), scheduler.WorkModeLoadFirst); err != nil {
		t.Fatal(err)
		return
	}
	if err = s.SetLoadFirstStopDischarge(t.Context(), 100); err != nil {
		t.Fatal(err)
		return
	}
	if err = s.SetCurrentSOC(t.Context(), 100); err != nil {
		t.Fatal(err)
	}
	soc, err := s.GetCurrentSOC(t.Context())
	if err != nil {
		t.Fatal(err)
		return
	}
	if soc != 100 {
		t.Fail()
	}
}

var scenarios = []struct {
	name                           string
	initialBattery                 int64
	initialBatteryFirstGridCharge  string
	initialWorkModePriority        string
	targetBattery                  int64
	targetBatteryFirstGridCharge   string
	targetWorkModePriority         string
	currentBattery                 int64
	expectedBattery                int64
	expectedBatteryFirstGridCharge string
	expectedWorkModePriority       string
}{
	{
		name:                           "Battery Charging, Current SOC Below target",
		initialBattery:                 10,
		initialBatteryFirstGridCharge:  scheduler.BatteryFirstGridChargeDisabled,
		initialWorkModePriority:        scheduler.WorkModeLoadFirst,
		targetBattery:                  100,
		targetBatteryFirstGridCharge:   scheduler.BatteryFirstGridChargeEnabled,
		targetWorkModePriority:         scheduler.WorkModeBatteryFirst,
		currentBattery:                 11,
		expectedBattery:                11,
		expectedBatteryFirstGridCharge: scheduler.BatteryFirstGridChargeEnabled,
		expectedWorkModePriority:       scheduler.WorkModeBatteryFirst,
	},
	{
		name:                           "Already Charged Scenario",
		initialBattery:                 100,
		initialBatteryFirstGridCharge:  scheduler.BatteryFirstGridChargeDisabled,
		initialWorkModePriority:        scheduler.WorkModeLoadFirst,
		targetBattery:                  50,
		targetBatteryFirstGridCharge:   scheduler.BatteryFirstGridChargeEnabled,
		targetWorkModePriority:         scheduler.WorkModeBatteryFirst,
		currentBattery:                 99,
		expectedBattery:                99,
		expectedBatteryFirstGridCharge: scheduler.BatteryFirstGridChargeDisabled,
		expectedWorkModePriority:       scheduler.WorkModeLoadFirst,
	},
	{
		name:                           "Discharge below target Scenario",
		initialBattery:                 50,
		initialBatteryFirstGridCharge:  scheduler.BatteryFirstGridChargeDisabled,
		initialWorkModePriority:        scheduler.WorkModeLoadFirst,
		targetBattery:                  50,
		targetBatteryFirstGridCharge:   scheduler.BatteryFirstGridChargeEnabled,
		targetWorkModePriority:         scheduler.WorkModeBatteryFirst,
		currentBattery:                 40,
		expectedBattery:                40,
		expectedBatteryFirstGridCharge: scheduler.BatteryFirstGridChargeEnabled,
		expectedWorkModePriority:       scheduler.WorkModeBatteryFirst,
	},
	{
		name:                           "Discharge above target Scenario",
		initialBattery:                 50,
		initialBatteryFirstGridCharge:  scheduler.BatteryFirstGridChargeDisabled,
		initialWorkModePriority:        scheduler.WorkModeLoadFirst,
		targetBattery:                  60,
		targetBatteryFirstGridCharge:   scheduler.BatteryFirstGridChargeEnabled,
		targetWorkModePriority:         scheduler.WorkModeBatteryFirst,
		currentBattery:                 70,
		expectedBattery:                70,
		expectedBatteryFirstGridCharge: scheduler.BatteryFirstGridChargeDisabled,
		expectedWorkModePriority:       scheduler.WorkModeLoadFirst,
	},
	{
		name:                           "Start Discharging",
		initialBattery:                 100,
		initialBatteryFirstGridCharge:  scheduler.BatteryFirstGridChargeEnabled,
		initialWorkModePriority:        scheduler.WorkModeBatteryFirst,
		targetBattery:                  10,
		targetBatteryFirstGridCharge:   scheduler.BatteryFirstGridChargeDisabled,
		targetWorkModePriority:         scheduler.WorkModeLoadFirst,
		currentBattery:                 40,
		expectedBattery:                40,
		expectedBatteryFirstGridCharge: scheduler.BatteryFirstGridChargeDisabled,
		expectedWorkModePriority:       scheduler.WorkModeLoadFirst,
	},
}

func TestIntervertCurrentSOCHigherThanTargetSoc(t *testing.T) {
	var p scheduler.ControllablePowerPlant
	fc := fakeclient{plant: p}
	s, err := solarassistant.New(t.Context(), slog.New(slog.DiscardHandler), solarassistant.WithMqttClient(&fc))
	if err != nil {
		t.Fatal(err)
		return
	}
	fc.plant = s
	for _, tt := range scenarios {
		t.Run(tt.name, func(t *testing.T) {
			// init
			if err = s.SetCurrentSOC(t.Context(), tt.initialBattery); err != nil {
				t.Fatal(err)
				return
			}
			if err = s.SetCurrentDeviceMode(t.Context(), tt.initialWorkModePriority); err != nil {
				t.Fatal(err)
				return
			}
			if err = s.SetCurrentBatteryFirstGridCharge(t.Context(), tt.initialBatteryFirstGridCharge); err != nil {
				t.Fatal(err)
				return
			}

			// set inverter state
			if err = s.Process(t.Context(), tt.targetBatteryFirstGridCharge, tt.targetWorkModePriority, tt.targetBattery); err != nil {
				t.Fatal(err)
				return
			}

			// set some realtime change
			//s.SetCurrentDeviceMode(tt.currentWorkModePriority)
			//s.SetCurrentBatteryFirstGridCharge(tt.currentBatteryFirstGridCharge)
			err = s.SetCurrentSOC(t.Context(), tt.currentBattery)
			if err != nil {
				t.Fatal(err)
				return
			}
			// review targets being handled
			//TargetSoc, err := s.GetTarGetSoc(ctx context.Context)
			//if err != nil {
			//	t.Fatal(err)
			//	return
			//}
			//if TargetSoc != tt.targetBattery {
			//	t.Fail()
			//}
			//
			//if s.GetTargetBatteryFirstGridCharge() != tt.targetBatteryFirstGridCharge {
			//	t.Fail()
			//}
			//if s.GetTargetDeviceMode() != tt.targetWorkModePriority {
			//	t.Fail()
			//}

			soc, err := s.GetCurrentSOC(t.Context())
			if err != nil {
				t.Fatal(err)
				return
			}
			if soc != tt.expectedBattery {
				t.Fatal(err)
				return
			}
			deviceMode, err := s.GetCurrentDeviceMode(t.Context())
			if err != nil {
				t.Fatal(err)
				return
			}
			if deviceMode != tt.expectedWorkModePriority {
				t.Fail()
			}

			batteryFirstGridCharge, err := s.GetCurrentBatteryFirstGridCharge(t.Context())
			if err != nil {
				t.Fatal(err)
				return
			}
			if batteryFirstGridCharge != tt.expectedBatteryFirstGridCharge {
				t.Fail()
				return
			}
		})
	}
}
