package devices

// modelName переводит технический номер Apple в название, которое знает
// владелец. Чего нет в списке, показывается как есть.
func modelName(model string) string {
	if name, ok := appleModels[model]; ok {
		return name
	}
	return model
}

// appleModels сверен по двум открытым спискам: react-native-device-info 15.0.2 и
// ios-device-list 1.1.37. У iPad они расходятся в поколениях, поэтому названо
// только семейство.
var appleModels = map[string]string{
	"iPhone9,1": "iPhone 7", "iPhone9,3": "iPhone 7",
	"iPhone9,2": "iPhone 7 Plus", "iPhone9,4": "iPhone 7 Plus",
	"iPhone10,1": "iPhone 8", "iPhone10,4": "iPhone 8",
	"iPhone10,2": "iPhone 8 Plus", "iPhone10,5": "iPhone 8 Plus",
	"iPhone10,3": "iPhone X", "iPhone10,6": "iPhone X",
	"iPhone11,2": "iPhone XS", "iPhone11,4": "iPhone XS Max", "iPhone11,6": "iPhone XS Max", "iPhone11,8": "iPhone XR",
	"iPhone12,1": "iPhone 11", "iPhone12,3": "iPhone 11 Pro", "iPhone12,5": "iPhone 11 Pro Max",
	"iPhone12,8": "iPhone SE 2",
	"iPhone13,1": "iPhone 12 mini", "iPhone13,2": "iPhone 12", "iPhone13,3": "iPhone 12 Pro", "iPhone13,4": "iPhone 12 Pro Max",
	"iPhone14,2": "iPhone 13 Pro", "iPhone14,3": "iPhone 13 Pro Max", "iPhone14,4": "iPhone 13 mini", "iPhone14,5": "iPhone 13",
	"iPhone14,6": "iPhone SE 3",
	"iPhone14,7": "iPhone 14", "iPhone14,8": "iPhone 14 Plus", "iPhone15,2": "iPhone 14 Pro", "iPhone15,3": "iPhone 14 Pro Max",
	"iPhone15,4": "iPhone 15", "iPhone15,5": "iPhone 15 Plus", "iPhone16,1": "iPhone 15 Pro", "iPhone16,2": "iPhone 15 Pro Max",
	"iPhone17,3": "iPhone 16", "iPhone17,4": "iPhone 16 Plus", "iPhone17,1": "iPhone 16 Pro", "iPhone17,2": "iPhone 16 Pro Max",
	"iPhone17,5": "iPhone 16e",
	"iPhone18,3": "iPhone 17", "iPhone18,1": "iPhone 17 Pro", "iPhone18,2": "iPhone 17 Pro Max", "iPhone18,4": "iPhone Air",

	"iPad6,11": "iPad", "iPad6,12": "iPad", "iPad7,5": "iPad", "iPad7,6": "iPad", "iPad7,11": "iPad", "iPad7,12": "iPad",
	"iPad11,7": "iPad", "iPad12,1": "iPad", "iPad12,2": "iPad", "iPad13,18": "iPad", "iPad13,19": "iPad",
	"iPad5,1": "iPad mini", "iPad5,2": "iPad mini", "iPad11,1": "iPad mini", "iPad11,2": "iPad mini",
	"iPad14,1": "iPad mini", "iPad14,2": "iPad mini",
	"iPad5,3": "iPad Air", "iPad5,4": "iPad Air", "iPad11,3": "iPad Air", "iPad11,4": "iPad Air",
	"iPad13,1": "iPad Air", "iPad13,2": "iPad Air", "iPad13,16": "iPad Air", "iPad13,17": "iPad Air",
	"iPad14,8": "iPad Air", "iPad14,9": "iPad Air", "iPad14,10": "iPad Air", "iPad14,11": "iPad Air",
	"iPad6,3": "iPad Pro", "iPad6,4": "iPad Pro", "iPad6,7": "iPad Pro", "iPad6,8": "iPad Pro",
	"iPad7,1": "iPad Pro", "iPad7,2": "iPad Pro", "iPad7,3": "iPad Pro", "iPad7,4": "iPad Pro",
	"iPad8,1": "iPad Pro", "iPad8,2": "iPad Pro", "iPad8,3": "iPad Pro", "iPad8,4": "iPad Pro",
	"iPad8,5": "iPad Pro", "iPad8,6": "iPad Pro", "iPad8,7": "iPad Pro", "iPad8,8": "iPad Pro",
	"iPad8,9": "iPad Pro", "iPad8,10": "iPad Pro", "iPad8,11": "iPad Pro", "iPad8,12": "iPad Pro",
	"iPad13,4": "iPad Pro", "iPad13,5": "iPad Pro", "iPad13,6": "iPad Pro", "iPad13,7": "iPad Pro",
	"iPad13,8": "iPad Pro", "iPad13,9": "iPad Pro", "iPad13,10": "iPad Pro", "iPad13,11": "iPad Pro",
	"iPad14,3": "iPad Pro", "iPad14,4": "iPad Pro", "iPad14,5": "iPad Pro", "iPad14,6": "iPad Pro",
	"iPad16,3": "iPad Pro", "iPad16,4": "iPad Pro", "iPad16,5": "iPad Pro", "iPad16,6": "iPad Pro",
}
