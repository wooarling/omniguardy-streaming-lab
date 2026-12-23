package com.omniguardy.streaminglab.frame.model;

import com.omniguardy.streaminglab.exception.LabException;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import javax.imageio.ImageIO;
import javax.imageio.ImageReader;
import javax.imageio.stream.MemoryCacheImageInputStream;
import org.springframework.http.HttpStatus;

public final class JpegValidator {

    private JpegValidator() {}

    public static String validate(byte[] jpeg, String reportedSha256, long maxPixels) {
        if (jpeg.length < 4 || jpeg[0] != (byte) 0xff || jpeg[1] != (byte) 0xd8
                || jpeg[jpeg.length - 2] != (byte) 0xff || jpeg[jpeg.length - 1] != (byte) 0xd9) {
            throw invalid("Body must contain one complete JPEG");
        }

        String sha256 = sha256(jpeg);
        if (!sha256.equalsIgnoreCase(reportedSha256)) {
            throw new LabException(HttpStatus.UNPROCESSABLE_ENTITY, "CHECKSUM_MISMATCH", "Checksum does not match the JPEG");
        }

        // 디코딩 전에 픽셀 상한을 검사하고 ImageIO의 디스크 캐시를 사용하지 않는다.
        ImageReader reader = ImageIO.getImageReadersByFormatName("JPEG").next();
        try (var input = new MemoryCacheImageInputStream(new ByteArrayInputStream(jpeg))) {
            reader.setInput(input, true, true);
            if ((long) reader.getWidth(0) * reader.getHeight(0) > maxPixels) {
                throw new LabException(HttpStatus.PAYLOAD_TOO_LARGE, "JPEG_PIXEL_LIMIT", "JPEG pixel limit exceeded");
            }
            reader.read(0).flush();
        } catch (IOException | IllegalArgumentException ex) {
            throw invalid("JPEG could not be decoded");
        } finally {
            reader.dispose();
        }
        return sha256;
    }

    public static String sha256(byte[] jpeg) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(jpeg));
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException(ex);
        }
    }

    private static LabException invalid(String message) {
        return new LabException(HttpStatus.UNPROCESSABLE_ENTITY, "INVALID_JPEG", message);
    }
}
