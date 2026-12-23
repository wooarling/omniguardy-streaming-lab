package com.omniguardy.streaminglab.experiment;

import java.awt.image.BufferedImage;
import java.awt.image.DataBufferInt;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import javax.imageio.IIOImage;
import javax.imageio.ImageIO;
import javax.imageio.ImageWriteParam;
import javax.imageio.stream.MemoryCacheImageOutputStream;

final class JpegDataset {

    record Sample(byte[] jpeg, String sha256) {}

    private JpegDataset() {}

    static List<Sample> create(int width, int height, float quality, long seed, int samples) throws IOException {
        var random = new Random(seed);
        var image = new BufferedImage(width, height, BufferedImage.TYPE_INT_RGB);
        int[] pixels = ((DataBufferInt) image.getRaster().getDataBuffer()).getData();
        var writer = ImageIO.getImageWritersByFormatName("JPEG").next();
        var params = writer.getDefaultWriteParam();
        params.setCompressionMode(ImageWriteParam.MODE_EXPLICIT);
        params.setCompressionQuality(quality);

        List<Sample> result = new ArrayList<>(samples);
        try {
            for (int sample = 0; sample < samples; sample++) {
                for (int y = 0; y < height; y++) {
                    for (int x = 0; x < width; x++) {
                        int noise = random.nextInt(64);
                        int red = (x * 3 + sample * 17 + noise) & 255;
                        int green = (y * 3 + sample * 29 + noise) & 255;
                        int blue = (x + y + sample * 41 + noise) & 255;
                        pixels[y * width + x] = (red << 16) | (green << 8) | blue;
                    }
                }
                var bytes = new ByteArrayOutputStream();
                try (var output = new MemoryCacheImageOutputStream(bytes)) {
                    writer.setOutput(output);
                    writer.write(null, new IIOImage(image, null, null), params);
                }
                byte[] jpeg = bytes.toByteArray();
                result.add(new Sample(jpeg, Checksums.sha256(jpeg)));
            }
        } finally {
            writer.dispose();
            image.flush();
        }
        return List.copyOf(result);
    }
}
